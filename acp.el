;;; acp.el --- An ACP (Agent Client Protocol) implementation -*- lexical-binding: t; -*-

;; Copyright (C) 2024 Alvaro Ramirez

;; Author: Alvaro Ramirez https://xenodium.com
;; URL: https://github.com/xenodium/acp.el
;; Version: 0.22.1
;; Package-Requires: ((emacs "28.1"))

(defconst acp-package-version "0.22.1")

;; This package is free software; you can redistribute it and/or modify
;; it under the terms of the GNU General Public License as published by
;; the Free Software Foundation; either version 3, or (at your option)
;; any later version.

;; This package is distributed in the hope that it will be useful,
;; but WITHOUT ANY WARRANTY; without even the implied warranty of
;; MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
;; GNU General Public License for more details.

;; You should have received a copy of the GNU General Public License
;; along with GNU Emacs.  If not, see <https://www.gnu.org/licenses/>.

;;; Commentary:
;;
;; acp.el implements ACP (Agent Client Protocol) as per spec
;; https://agentclientprotocol.com
;;
;; Note: This package is in the very early stage and is likely
;; incomplete or may have some rough edges.
;;
;; Report issues at https://github.com/xenodium/acp.el/issues
;;
;; ✨ Please support this work https://github.com/sponsors/xenodium ✨

;;; Code:

(require 'map)
(require 'json)
(eval-when-compile
  (require 'cl-lib))
(require 'acp-traffic)

(defconst acp--jsonrpc-version "2.0")

(defgroup acp nil
  "ACP (Agent Client Protocol) implementation."
  :group 'tools
  :prefix "acp-")

(defcustom acp-logging-enabled nil
  "Whether to log ACP traffic and messages to the logs buffer.
See `acp-logs-buffer' to view the resulting log."
  :type 'boolean
  :group 'acp)

(defcustom acp-drain-time-budget 0.02
  "Seconds a single message-queue drain may spend routing messages.

Routing runs client handlers, which typically render.  Once the budget
is spent, the drain reschedules itself so Emacs can redisplay and read
input before routing resumes.  Order is preserved and nothing is
dropped.

At least one message is routed per drain, so a budget smaller than a
single handler still makes progress.  Nil drains the whole queue in one
callback."
  :type '(choice (number :tag "Seconds")
                 (const :tag "No limit" nil))
  :group 'acp)

(defvar acp-instance-count 0)

(cl-defun acp-make-client (&key context-buffer command command-params environment-variables
                                request-sender notification-sender request-resolver
                                response-sender outgoing-request-decorator)
  "Create an ACP client.

This returns a alist representing the client.

CONTEXT-BUFFER becomes `current-buffer' for all APIs invoking callbacks
unless overridden by them.  For example:

  - `acp-send-request'
  - `acp-subscribe-to-notifications'
  - `acp-subscribe-to-requests'
  - `acp-subscribe-to-errors'
  - `acp-subscribe-to-disconnects'
  - `acp-subscribe-to-handler-errors'

COMMAND is the binary or command-line utility to invoke.
COMMAND-PARAMS is a list of strings for command arguments.
ENVIRONMENT-VARIABLES is a list of strings in the form \"VAR=foo\".

REQUEST-SENDER, NOTIFICATION-SENDER, REQUEST-RESOLVER, and RESPONSE-SENDER are
functions for advanced customization or testing.

OUTGOING-REQUEST-DECORATOR is an optional function of the form
\(lambda (request) ...) that receives the JSON-RPC request object
before it is sent and returns a (possibly modified) request.
If the decorator returns nil, the original request is sent and
the error is logged."
  (unless command
    (error ":command is required"))
  (list (cons :context-buffer context-buffer)
        (cons :instance-count (acp--increment-instance-count))
        (cons :process nil)
        (cons :command command)
        (cons :command-params command-params)
        (cons :environment-variables environment-variables)
        (cons :pending-requests ())
        (cons :request-id 0)
        (cons :notification-handlers ())
        (cons :request-handlers ())
        (cons :error-handlers ())
        (cons :disconnect-handlers ())
        (cons :handler-error-handlers ())
        (cons :request-sender (or request-sender #'acp--request-sender))
        (cons :notification-sender (or notification-sender #'acp--notification-sender))
        (cons :request-resolver (or request-resolver #'acp--request-resolver))
        (cons :response-sender (or response-sender #'acp--response-sender))
        (cons :outgoing-request-decorator outgoing-request-decorator)))

(defun acp--client-started-p (client)
  "Return non-nil if CLIENT process has been started."
  (and (map-elt client :process)
       (process-live-p (map-elt client :process))))

(defconst acp--diagnostics-buffer-name "*ACP diagnostics*"
  "Name of the buffer keeping how agents ended, and their last stderr.

Shared by all clients and never displayed, so it outlives them.")

(defvar acp--diagnostics-max-chars 262144
  "Maximum size of the diagnostics buffer, in characters.")

(defvar acp--stderr-max-chars 65536
  "Maximum stderr kept for each agent process, in characters.")

(cl-defun acp--start-client (&key client)
  "Start CLIENT."
  (unless client
    (error ":client is required"))
  (unless (map-elt client :command)
    (error ":command is required"))
  (unless (executable-find (map-elt client :command)
                           (file-remote-p default-directory))
    (error "\"%s\" command line utility not found.  Please install it" (map-elt client :command)))
  ;; Also refused once its process ended: the agent replacing it would
  ;; get its first request without ever being initialized.
  (when (map-elt client :process)
    (error "ACP client already started; initialize a new client before resuming"))
  (let* ((coding-system-for-read 'utf-8-unix)
         (coding-system-for-write 'utf-8-unix)
         (pending-input "")
         (pending-stderr "")
         (message-queue nil)
         (message-queue-busy nil)
         (drain-queue nil)
         (end-process nil)
         (ended nil)
         (process-environment (append (map-elt client :environment-variables)
                                      process-environment))
         (stderr-buffer (get-buffer-create (format "acp-client-stderr(%s)-%s"
                                                   (map-elt client :command)
                                                   (map-elt client :instance-count)))))
    (with-current-buffer stderr-buffer
      (add-hook 'after-change-functions
                (lambda (beg end _len)
                  (let ((raw-output (buffer-substring-no-properties beg end))
                        (start 0)
                        pos)
                    (acp--log client "STDERR" "%s" (string-trim raw-output))
                    ;; Stderr read before the exit is reported with it,
                    ;; and what comes later follows.
                    (when ended
                      (acp--log-diagnostic raw-output))
                    ;; Stderr arrives in arbitrary chunks.  Hold back any
                    ;; partial line until its newline arrives (or the
                    ;; process exits), so handlers get whole lines.
                    ;;
                    ;; Unlike stdout, whose newline merely delimits JSON
                    ;; messages, each line keeps its newline: consumers
                    ;; append messages to reconstruct stderr verbatim.
                    (setq pending-stderr (concat pending-stderr raw-output))
                    (while (setq pos (string-search "\n" pending-stderr start))
                      (acp--route-stderr-line
                       :client client
                       :line (substring pending-stderr start (1+ pos)))
                      (setq start (1+ pos)))
                    (setq pending-stderr (substring pending-stderr start))
                    (when (> (buffer-size) acp--stderr-max-chars)
                      (let ((inhibit-modification-hooks t))
                        (delete-region (point-min)
                                       (- (point-max) acp--stderr-max-chars))))))
                nil t))
    ;; Drains the queue in order, resetting the busy flag via
    ;; `unwind-protect' and rescheduling itself when messages are left
    ;; behind.  A non-local exit would otherwise unwind out of the timer
    ;; with the queue still flagged busy, so no later message is ever
    ;; routed and the client silently stops responding.
    ;;
    ;; Timers run with `inhibit-quit' bound to t, so a bare C-g cannot
    ;; interrupt a drain.  Exits still arrive from a handler reading
    ;; input (aborting a minibuffer prompt signals `quit'), from
    ;; quitting the debugger when `debug-on-error' is set, and from any
    ;; error signalled outside the contained handler calls below.
    ;;
    ;; Each drain stops once `acp-drain-time-budget' is spent, leaving
    ;; the rest to the reschedule below.
    (setq drain-queue
          (lambda ()
            (let ((deadline (when acp-drain-time-budget
                              (+ (float-time) acp-drain-time-budget)))
                  ;; A fontification function calling `sit-for' (as
                  ;; emojify does) runs this timer mid-redisplay, where
                  ;; handlers inserting text abort Emacs (agent-shell
                  ;; #953).  Route nothing then and retry shortly.
                  (deferred (or inhibit-redisplay inhibit-modification-hooks))
                  ;; Checked after routing, so every drain routes at
                  ;; least one message and a tiny budget can't spin.
                  (within-budget t))
              (unwind-protect
                  (while (and message-queue within-budget (not deferred))
                    ;; Bind print variables so the debugger
                    ;; can safely print the client alist
                    ;; without infinite recursion (#360).
                    (let ((message (car message-queue))
                          ;; Handle circular refs in client alist.
                          (print-circle t)
                          ;; Cap nesting depth.
                          (print-level 25)
                          ;; Cap list elements printed.
                          (print-length 200))
                      (setq message-queue (cdr message-queue))
                      (acp--route-incoming-message
                       :message message
                       :client client
                       :on-notification
                       (lambda (notification)
                         (dolist (handler (map-elt client :notification-handlers))
                           (condition-case-unless-debug err
                               (funcall handler notification)
                             (error
                              (acp--log client "NOTIFICATION HANDLER ERROR"
                                        "Failed with error: %S" err)))))
                       :on-request
                       (lambda (request)
                         (dolist (handler (map-elt client :request-handlers))
                           (condition-case-unless-debug err
                               (funcall handler request)
                             (error
                              (acp--log client "REQUEST HANDLER ERROR"
                                        "Failed with error: %S" err))))))
                      (setq within-budget (or (null deadline)
                                              (< (float-time) deadline)))))
                ;; Keep the busy flag raised while a drain is still
                ;; pending, so the filter doesn't schedule a second one.
                ;; A deferred retry must not be due at once: Emacs keeps
                ;; running due timers before returning from a wait, so
                ;; one that keeps rescheduling itself at 0 hangs it.
                (if message-queue
                    (run-at-time (if deferred 0.05 0) nil drain-queue)
                  (setq message-queue-busy nil))))))
    ;; The agent may exit right after its last messages, so those still
    ;; queued are routed first: a final response completes its request,
    ;; rather than failing it.  Nothing queued matters to a process the
    ;; client no longer uses.
    (setq end-process
          (lambda (process event)
            (cond (ended)
                  ((and (eq process (map-elt client :process))
                        (or message-queue message-queue-busy))
                   (run-at-time 0.01 nil end-process process event))
                  (t
                   (setq ended t)
                   (unwind-protect
                       (acp--process-ended :client client
                                           :process process
                                           :event event
                                           :stderr-buffer stderr-buffer)
                     (acp--release-stderr-buffer stderr-buffer))))))
    (let ((process (make-process
                    :name (format "acp-client(%s)-%s"
                                  (map-elt client :command)
                                  (map-elt client :instance-count))
                    :command (cons (map-elt client :command)
                                   (map-elt client :command-params))
                    :stderr stderr-buffer
                    :connection-type 'pipe
                    :noquery t
                    ;; Start the process with TRAMP if `default-directory' is remote
                    :file-handler (file-remote-p default-directory)
                    :filter (lambda (_proc input)
                              (acp--log client "INCOMING TEXT" "%s" input)
                              (setq pending-input (concat pending-input input))
                              (let ((start 0) pos)
                                (while (setq pos (string-search "\n" pending-input start))
                                  (let ((json (substring pending-input start pos)))
                                    (acp--log client "INCOMING LINE" "%s" json)
                                    (when-let* ((object (condition-case nil
                                                            (acp--parse-json json)
                                                          (error
                                                           (acp--log client "JSON PARSE ERROR" "Invalid JSON: %s" json)
                                                           nil))))
                                      (setq message-queue
                                            (append message-queue
                                                    (list (acp--make-message :json json :object object))))
                                      (unless message-queue-busy
                                        (setq message-queue-busy t)
                                        (run-at-time 0 nil drain-queue))))
                                  (setq start (1+ pos)))
                                (setq pending-input (substring pending-input start))))
                    :sentinel (lambda (process event)
                                ;; Flush a final stderr line lacking its
                                ;; newline.  Unlike a partial JSON message
                                ;; on stdout, it's still worth showing
                                ;; (often the agent's last words).
                                (unless (string-empty-p pending-stderr)
                                  (acp--route-stderr-line
                                   :client client
                                   :line pending-stderr)
                                  (setq pending-stderr ""))
                                (when (memq (process-status process)
                                            '(exit signal failed closed))
                                  (funcall end-process process event))))))
      ;; Stderr has a process of its own, which may still hold the
      ;; agent's last words once the agent exited.
      (when-let* ((reader (get-buffer-process stderr-buffer)))
        (set-process-query-on-exit-flag reader nil)
        (set-process-sentinel reader (lambda (_reader _event)
                                       (when ended
                                         (acp--release-stderr-buffer stderr-buffer)))))
      (map-put! client :process process))))

(defun acp--log-diagnostic (text)
  "Append TEXT to the diagnostics buffer, dropping its oldest text when full.

Unlike the log, kept whether or not `acp-logging-enabled' is set, since
nobody expects the failure it explains.  For example:

  2026-01-31T10:20:30+0000 my-agent pid=123 shell=*shell*: Adapter
  disconnected: exited abnormally with code 1 (exit 1)
  Error: Cannot find module"
  (with-current-buffer (get-buffer-create acp--diagnostics-buffer-name)
    (let ((inhibit-read-only t))
      (goto-char (point-max))
      (insert text)
      (when (> (buffer-size) acp--diagnostics-max-chars)
        (delete-region (point-min) (- (point-max) acp--diagnostics-max-chars))))))

(cl-defun acp--process-ended (&key client process event stderr-buffer)
  "Record that PROCESS ended with EVENT, then tell CLIENT.

STDERR-BUFFER's text goes to the diagnostics buffer.  CLIENT's pending
requests fail and its disconnect handlers run, unless PROCESS is not
its process any more, as after `acp-shutdown'."
  (let ((detail (format "Adapter disconnected: %s (exit %s)"
                        (string-trim event) (process-exit-status process)))
        (context-buffer (map-elt client :context-buffer)))
    (acp--log-diagnostic
     (format "\n%s %s pid=%s shell=%s: %s\n%s"
             (format-time-string "%FT%T%z")
             (map-elt client :command)
             (process-id process)
             (and (buffer-live-p context-buffer) (buffer-name context-buffer))
             detail
             (if (buffer-live-p stderr-buffer)
                 (with-current-buffer stderr-buffer
                   (buffer-substring-no-properties (point-min) (point-max)))
               "[stderr was already unavailable]\n")))
    (when (eq process (map-elt client :process))
      (unwind-protect
          (acp--fail-pending-requests :client client :event event)
        (acp--run-handlers :client client
                           :handlers (map-elt client :disconnect-handlers)
                           :argument detail
                           :label "DISCONNECT HANDLER ERROR")))))

(cl-defun acp--run-handlers (&key client handlers argument label)
  "Call each of CLIENT's HANDLERS with ARGUMENT, logging errors under LABEL.

Contained, as handlers run while routing messages, which an error would
unwind out of."
  (dolist (handler handlers)
    (condition-case-unless-debug err
        (funcall handler argument)
      (error
       (acp--log client label "Failed with error: %S" err)))))

(defun acp--release-stderr-buffer (buffer)
  "Kill BUFFER, an ended agent's stderr, once nothing writes to it."
  (when (and (buffer-live-p buffer)
             (not (process-live-p (get-buffer-process buffer))))
    (kill-buffer buffer)))

(defvar acp--shutdown-grace-period 5
  "Seconds `acp-shutdown' waits for the agent to exit before killing it.

Shutdown first sends the agent's process group SIGTERM, so the agent
can stop the processes it started itself, such as tool commands running
in their own sessions.  A SIGKILL leaves those running.")

(defun acp--make-internal-error (message)
  "Build a synthetic JSON-RPC-shaped error alist with MESSAGE.

Used for errors synthesized locally rather than received from the
agent over the wire.  Code -32603 is JSON-RPC's \"Internal error\"."
  (acp-make-error :code -32603 :message message))

(cl-defun acp--call-request-failure (&key client incoming-response error-data message)
  "Invoke INCOMING-RESPONSE's failure callback with ERROR-DATA and MESSAGE."
  (with-temp-buffer ;; Fallback to a temp buffer
    (with-current-buffer (or (map-elt incoming-response :buffer)
                             (map-elt client :context-buffer)
                             (current-buffer))
      (let ((callback (map-elt incoming-response :on-failure)))
        ;; Contained: an erroring callback would otherwise unwind out
        ;; of the timer draining the message queue, leaving it flagged
        ;; busy so no later message is ever routed.
        (condition-case-unless-debug err
            (if (>= (cdr (func-arity callback)) 2)
                (funcall callback error-data message)
              (funcall callback error-data))
          (error
           (acp--log client "RESPONSE HANDLER ERROR"
                     "Failed with error: %S" err)
           (acp--handler-failed :client client :err err)))))))

(cl-defun acp--handler-failed (&key client err)
  "Record ERR, signaled by a handler of CLIENT's responses, and report it.

Goes to the diagnostics buffer, then to the handlers subscribed with
`acp-subscribe-to-handler-errors'."
  (let ((detail (error-message-string err))
        (context-buffer (map-elt client :context-buffer)))
    (acp--log-diagnostic
     (format "\n%s %s shell=%s: response handler failed: %s\n"
             (format-time-string "%FT%T%z")
             (map-elt client :command)
             (and (buffer-live-p context-buffer) (buffer-name context-buffer))
             detail))
    (acp--run-handlers :client client
                       :handlers (map-elt client :handler-error-handlers)
                       :argument detail
                       :label "HANDLER ERROR HANDLER ERROR")))

(cl-defun acp--fail-handled-response (&key client incoming-response message err)
  "Fail the request behind INCOMING-RESPONSE, whose handler signaled ERR.

A request CLIENT can't handle the response of, MESSAGE, is as good as
refused by the agent.  Its caller waits for one of the two callbacks,
and would wait forever once :on-success was cut short."
  (when (map-elt incoming-response :on-failure)
    (acp--call-request-failure
     :client client
     :incoming-response incoming-response
     :error-data (acp--make-internal-error (error-message-string err))
     :message message))
  (acp--handler-failed :client client :err err))

(cl-defun acp--fail-pending-requests (&key client event)
  "Invoke `:on-failure' for any pending requests on CLIENT.

EVENT is the sentinel event string describing why the process ended.
Each pending callback receives a synthetic JSON-RPC error matching the
shape used by `acp--route-incoming-message' for response failures."
  (let* ((pending (map-elt client :pending-requests))
         (trimmed (string-trim event))
         (error-message "Agent process ended before completing request")
         (error-data (acp--make-internal-error
                      (if (string-empty-p trimmed)
                          error-message
                        (format "%s: %s" error-message trimmed)))))
    (map-put! client :pending-requests nil)
    (dolist (entry pending)
      (when-let* ((incoming-response (cdr entry))
                  ((map-elt incoming-response :on-failure)))
        (condition-case-unless-debug err
            (acp--call-request-failure
             :client client
             :incoming-response incoming-response
             :error-data error-data
             :message (acp--make-message
                       :object `((jsonrpc . ,acp--jsonrpc-version)
                                 (id . ,(car entry))
                                 (error . ,error-data))
                       :json nil))
          (error
           (acp--log client "REQUEST FAILURE CALLBACK ERROR"
                     "Failed with error: %S" err)))))))

(cl-defun acp-subscribe-to-notifications (&key client on-notification buffer)
  "Subscribe to incoming CLIENT notifications.

ON-NOTIFICATION is of the form: (lambda (notification))

and invoked with BUFFER as current."
  (unless client
    (error ":client is required"))
  (unless on-notification
    (error ":on-notification is required"))
  (let ((handlers (map-elt client :notification-handlers)))
    (push (lambda (notification)
            (with-temp-buffer ;; Fallback to a temp buffer
              (with-current-buffer (or (when (buffer-live-p buffer)
                                         buffer)
                                       (when (buffer-live-p (map-elt client :context-buffer))
                                         (map-elt client :context-buffer))
                                       (current-buffer))
                (funcall on-notification notification))))
          handlers)
    (map-put! client :notification-handlers handlers)))

(cl-defun acp-subscribe-to-requests (&key client on-request buffer)
  "Subscribe to incoming CLIENT requests.

ON-REQUEST is of the form: (lambda (request))

and invoked with BUFFER as current."
  (unless client
    (error ":client is required"))
  (unless on-request
    (error ":on-request is required"))
  (let ((handlers (map-elt client :request-handlers)))
    (push (lambda (request)
            (with-temp-buffer ;; Fallback to a temp buffer
              (with-current-buffer (or (when (buffer-live-p buffer)
                                         buffer)
                                       (when (buffer-live-p (map-elt client :context-buffer))
                                         (map-elt client :context-buffer))
                                       (current-buffer))
                (funcall on-request request))))
          handlers)
    (map-put! client :request-handlers handlers)))

(cl-defun acp-subscribe-to-errors (&key client on-error buffer)
  "Subscribe to agent errors using CLIENT.

ON-ERROR is of the form: (lambda (error))

and invoked with BUFFER as current.

Note: These are agent process errors.
      For request errors refer to corresponding API's on-error.

Agent stderr is delivered one line per error, each line keeping its
trailing newline.  A final line lacking a newline is delivered when
the agent process exits."
  (unless client
    (error ":client is required"))
  (unless on-error
    (error ":on-error is required"))
  (let ((handlers (map-elt client :error-handlers)))
    (push (lambda (error)
            (with-temp-buffer ;; Fallback to a temp buffer
              (with-current-buffer (or (when (buffer-live-p buffer)
                                         buffer)
                                       (when (buffer-live-p (map-elt client :context-buffer))
                                         (map-elt client :context-buffer))
                                       (current-buffer))
                (funcall on-error error))))
          handlers)
    (map-put! client :error-handlers handlers)))

(cl-defun acp-subscribe-to-disconnects (&key client on-disconnect buffer)
  "Subscribe to CLIENT's agent process ending without `acp-shutdown'.

ON-DISCONNECT is of the form: (lambda (detail))

and invoked with BUFFER as current.  DETAIL says how the process ended,
for example:

  \"Adapter disconnected: exited abnormally with code 1 (exit 1)\"

By then, everything the agent sent was routed and requests still in
flight failed.  An ended client can't be restarted: shut it down and
make a new one."
  (unless client
    (error ":client is required"))
  (unless on-disconnect
    (error ":on-disconnect is required"))
  (acp--subscribe :client client :key :disconnect-handlers
                  :handler on-disconnect :buffer buffer))

(cl-defun acp-subscribe-to-handler-errors (&key client on-handler-error buffer)
  "Subscribe to errors signaled by the handlers of CLIENT's responses.

ON-HANDLER-ERROR is of the form: (lambda (detail))

and invoked with BUFFER as current.  DETAIL is the error's message, for
example:

  \"Wrong type argument: stringp, nil\"

A request whose :on-success signals an error fails first, so its
:on-failure runs before ON-HANDLER-ERROR.  That covers most callers:
subscribe to also hear of a request that has no :on-failure, or one
whose :on-failure signals an error too."
  (unless client
    (error ":client is required"))
  (unless on-handler-error
    (error ":on-handler-error is required"))
  (acp--subscribe :client client :key :handler-error-handlers
                  :handler on-handler-error :buffer buffer))

(cl-defun acp--subscribe (&key client key handler buffer)
  "Add HANDLER to CLIENT's handlers under KEY, invoked with BUFFER as current."
  (map-put! client key
            (cons (lambda (argument)
                    (with-temp-buffer ;; Fallback to a temp buffer
                      (with-current-buffer (or (when (buffer-live-p buffer)
                                                 buffer)
                                               (when (buffer-live-p (map-elt client :context-buffer))
                                                 (map-elt client :context-buffer))
                                               (current-buffer))
                        (funcall handler argument))))
                  (map-elt client key))))

(cl-defun acp-shutdown (&key client)
  "Shutdown ACP CLIENT and release resources.

Each resource is released independently, so a partially torn down client
\(an exited process, an already killed log buffer, a client that was
never started) is still fully released.  Safe to call repeatedly."
  (unless client
    (error ":client is required"))
  (map-put! client :error-handlers nil)
  (map-put! client :disconnect-handlers nil)
  (map-put! client :handler-error-handlers nil)
  (map-put! client :notification-handlers nil)
  (map-put! client :request-handlers nil)
  (map-put! client :pending-requests nil)
  (when-let* ((process (map-elt client :process)))
    (when (process-live-p process)
      (set-process-filter process #'ignore)
      ;; A negative pid signals the agent's whole process group.
      ;; Remote (TRAMP) processes are signalled individually.
      (if (process-get process 'remote-pid)
          (signal-process process 'SIGTERM)
        (signal-process (- (process-id process)) 'SIGTERM))
      (run-at-time acp--shutdown-grace-period nil
                   (lambda ()
                     ;; `delete-process' sends nothing once the agent has
                     ;; exited, so kill the group explicitly to catch
                     ;; children the agent left behind.
                     (unless (process-get process 'remote-pid)
                       (ignore-errors
                         (signal-process (- (process-id process)) 'SIGKILL)))
                     (delete-process process))))
    (map-put! client :process nil))
  (when-let* ((buffer (get-buffer (acp--logs-buffer-name client))))
    (kill-buffer buffer))
  (when-let* ((buffer (get-buffer (acp--traffic-buffer-name client))))
    (kill-buffer buffer)))

(cl-defun acp-send-request (&key client request buffer on-success on-failure sync)
  "Send REQUEST from CLIENT.

ON-SUCCESS is of the form (lambda (response)).
ON-FAILURE is of the form (lambda (error)).

When non-nil SYNC, send request synchronously.
When BUFFER is provided, callbacks executed within buffer context."
  (unless client
    (error ":client is required"))
  (unless request
    (error ":request is required"))
  (unless (acp--client-started-p client)
    (acp--start-client :client client))
  (funcall (map-elt client :request-sender)
           :client client
           :request request
           :buffer buffer
           :on-success on-success
           :on-failure on-failure
           :sync sync))

(cl-defun acp-send-notification (&key client notification sync)
  "Send NOTIFICATION from CLIENT.

When non-nil SYNC, send notification synchronously."
  (unless client
    (error ":client is required"))
  (unless notification
    (error ":notification is required"))
  (unless (acp--client-started-p client)
    (acp--start-client :client client))
  (funcall (map-elt client :notification-sender)
           :client client
           :notification notification
           :sync sync))

(cl-defun acp--request-sender (&key client request buffer on-success on-failure sync)
  "Send REQUEST from CLIENT.

ON-SUCCESS is of the form (lambda (response)).
ON-FAILURE is of the form (lambda (error)).
BUFFER: When non-nil, override CLIENT `:buffer-context' (see `acp-make-client').
SYNC: When non-nil, send request synchronously."
  (unless client
    (error ":client is required"))
  (unless request
    (error ":request is required"))
  (unless (acp--client-started-p client)
    (acp--start-client :client client))
  (when-let* ((decorator (map-elt client :outgoing-request-decorator)))
    (if-let* ((decorated (funcall decorator request)))
        (setq request decorated)
      (acp--log client "DECORATOR ERROR"
                "Outgoing request decorator returned nil for \"%s\", sending original request"
                (map-elt request :method))))
  (let* ((method (map-elt request :method))
         (params (map-elt request :params))
         (proc (map-elt client :process))
         (request-id (1+ (map-elt client :request-id)))
         (request `((jsonrpc . ,acp--jsonrpc-version)
                    (method . ,method)
                    (id . ,request-id)
                    ,@(when params `((params . ,params)))))
         (result nil)
         (done nil))
    (map-put! client :request-id request-id)
    (map-put! client :pending-requests
              (cons (cons request-id `((:request . ,request)
                                       (:buffer . ,buffer)
                                       (:on-success . ,on-success)
                                       (:on-failure . ,on-failure)))
                    (map-elt client :pending-requests)))
    (when sync
      (map-put! (map-nested-elt client `(:pending-requests ,request-id)) :on-success
                (lambda (data)
                  (setq result data
                        done t)))
      (map-put! (map-nested-elt client `(:pending-requests ,request-id)) :on-failure
                (lambda (data)
                  (setq result data
                        done 'error))))
    (acp--log client "OUTGOING OBJECT" "%s" request)
    (let ((json (acp--serialize-json request)))
      (acp--log client "OUTGOING TEXT" "%s" json)
      (acp--log-traffic client 'outgoing 'request (acp--make-message :object request :json json))
      (process-send-string proc json))
    (when sync
      (while (not done)
        (accept-process-output proc 0.01))
      (if (eq done 'error)
          (error "ACP request failed: %s" result)
        result))))

(cl-defun acp-send-response (&key client response)
  "Send a request RESPONSE from CLIENT."
  (unless client
    (error ":client is required"))
  (unless response
    (error ":response is required"))
  (funcall (map-elt client :response-sender)
           :client client
           :response response))

(cl-defun acp--response-sender (&key client response)
  "Send a request RESPONSE from CLIENT."
  (unless client
    (error ":client is required"))
  (unless response
    (error ":response is required"))
  (let* ((request-id (map-elt response :request-id))
         (result-data (map-elt response :result))
         (error-data (map-elt response :error)))
    (let* ((proc (map-elt client :process))
           (response (if error-data
                         `((jsonrpc . ,acp--jsonrpc-version)
                           (id . ,request-id)
                           (error . ,error-data))
                       `((jsonrpc . ,acp--jsonrpc-version)
                         (id . ,request-id)
                         (result . ,result-data)))))
      (let ((json (acp--serialize-json response)))
        (acp--log-traffic client 'outgoing 'response (acp--make-message :object response :json json))
        (process-send-string proc json)))))

(cl-defun acp--notification-sender (&key client notification sync)
  "Send NOTIFICATION from CLIENT.

ON-SUCCESS is of the form (lambda (response)).
ON-FAILURE is of the form (lambda (error)).

When non-nil SYNC, send notification synchronously."
  (unless client
    (error ":client is required"))
  (unless notification
    (error ":notification is required"))
  (unless (acp--client-started-p client)
    (acp--start-client :client client))
  (let* ((method (map-elt notification :method))
         (params (map-elt notification :params))
         (proc (map-elt client :process))
         (notification `((jsonrpc . ,acp--jsonrpc-version)
                         (method . ,method)
                         ,@(when params `((params . ,params)))))
         (result nil)
         (done nil))
    (acp--log client "OUTGOING OBJECT" "%s" notification)
    (let ((json (acp--serialize-json notification)))
      (acp--log client "OUTGOING TEXT" "%s" json)
      (acp--log-traffic client 'outgoing 'notification (acp--make-message :object notification :json json))
      (process-send-string proc json))
    (when sync
      (while (not done)
        (accept-process-output proc 0.01))
      (if (eq done 'error)
          (error "ACP notification failed: %s" result)
        result))))

(cl-defun acp-make-initialize-request (&key protocol-version
                                            client-info
                                            read-text-file-capability
                                            write-text-file-capability
                                            elicitation-form-capability
                                            elicitation-url-capability
                                            session-cursors-capability)
  "Instantiate an \"initialize\" request.

PROTOCOL-VERSION is the version of the ACP protocol to use.
CLIENT-INFO is an optional alist with client information containing
keys like `name', `title', and `version'.
READ-TEXT-FILE-CAPABILITY is a boolean indicating if the client
can read text files.
WRITE-TEXT-FILE-CAPABILITY is a boolean indicating if the client
can write text files.
ELICITATION-FORM-CAPABILITY is a boolean indicating if the client
can render \"form\" elicitations.
ELICITATION-URL-CAPABILITY is a boolean indicating if the client
can render \"url\" elicitations.
SESSION-CURSORS-CAPABILITY is a boolean indicating if the client
handles \"cursor_update\" session updates (unstable, see
https://agentclientprotocol.com/rfds/session-cursors).

See https://agentclientprotocol.com/protocol/schema#initializerequest
and https://agentclientprotocol.com/protocol/schema#initializeresponse."
  (unless protocol-version
    (error ":protocol-version is required"))
  `((:method . "initialize")
    (:params . (,@(when client-info
                    `((clientInfo . ,client-info)))
                (protocolVersion . ,protocol-version)
                (clientCapabilities . ((fs . ((readTextFile . ,(if read-text-file-capability
                                                                   t
                                                                 :false))
                                              (writeTextFile . ,(if write-text-file-capability
                                                                    t
                                                                  :false))))
                                       ,@(when (or elicitation-form-capability
                                                   elicitation-url-capability)
                                           `((elicitation
                                              . (,@(when elicitation-form-capability
                                                     '((form . nil)))
                                                 ,@(when elicitation-url-capability
                                                     '((url . nil)))))))
                                       ,@(when session-cursors-capability
                                           '((session . ((cursors . nil)))))))))))

(cl-defun acp-make-authenticate-request (&key method-id method)
  "Instantiate an \"authenticate\" request.

METHOD-ID and METHOD (optionally) for authentication method to use.

See https://agentclientprotocol.com/protocol/schema#authenticaterequest."
  (unless method-id
    (error ":method-id is required"))
  `((:method . "authenticate")
    (:params . ,(append `((methodId . ,method-id))
                        (when method
                          `((authMethod . ,method)))))))

(cl-defun acp--make-system-prompt-param (&key system-prompt)
  "Return the \"systemPrompt\" session param appending SYSTEM-PROMPT.

Return nil if SYSTEM-PROMPT is nil, so callers can splice it in.

  (acp--make-system-prompt-param :system-prompt \"Be terse.\")
  ;; => ((systemPrompt (mode . \"append\")
  ;;                   (content . [((type . \"text\")
  ;;                                (text . \"Be terse.\"))])))

See https://agentclientprotocol.com/rfds/client-system-prompt."
  (when system-prompt
    `((systemPrompt . ((mode . "append")
                       (content . [((type . "text")
                                    (text . ,system-prompt))]))))))

(cl-defun acp-make-session-new-request (&key cwd mcp-servers meta system-prompt)
  "Instantiate a \"session/new\" request.

CWD is the current working directory for the session.
MCP-SERVERS is a list of MCP servers to use.
META is an optional alist of metadata to pass to the agent.
SYSTEM-PROMPT is an optional string appended to the agent's default
system prompt.  Only send it if the agent advertises the
`sessionCapabilities.systemPrompt' capability.

See https://agentclientprotocol.com/protocol/schema#newsessionrequest
and https://agentclientprotocol.com/protocol/schema#newsessionresponse."
  (unless cwd
    (error ":cwd is required"))
  `((:method . "session/new")
    ;; directory-file-name removes any trailing /
    (:params . ((cwd . ,(directory-file-name (expand-file-name cwd)))
                (mcpServers . ,(or mcp-servers []))
                ,@(when meta `((_meta . ,meta)))
                ,@(acp--make-system-prompt-param :system-prompt system-prompt)))))

(cl-defun acp-make-session-prompt-request (&key session-id prompt)
  "Instantiate a \"session/prompt\" request.

SESSION-ID is the ID of the session to send the prompt to.
PROMPT is the prompt string.

See https://agentclientprotocol.com/protocol/schema#promptrequest
and https://agentclientprotocol.com/protocol/schema#promptresponse."
  (unless session-id
    (error ":session-id is required"))
  (unless prompt
    (error ":prompt is required"))
  `((:method . "session/prompt")
    (:params . ((sessionId . ,session-id)
                (prompt . ,(vconcat prompt))))))

(cl-defun acp-make-session-set-mode-request (&key session-id mode-id)
  "Instantiate a \"session/set_mode\" request.

SESSION-ID is the ID of the session to change the mode for.
MODE-ID is the mode to set (e.g., \"default\", \"plan\", \"acceptEdits\",
\"bypassPermissions\").

See https://agentclientprotocol.com/protocol/session-modes"
  (unless session-id
    (error ":session-id is required"))
  (unless mode-id
    (error ":mode-id is required"))
  `((:method . "session/set_mode")
    (:params . ((sessionId . ,session-id)
                (modeId . ,mode-id)))))

(cl-defun acp-make-session-set-model-request (&key session-id model-id)
  "Instantiate a \"session/set_model\" request.

SESSION-ID is the ID of the session to change the model for.
MODEL-ID is the model to set (e.g., \"default\", \"haiku\").

This is a claude-code-acp extension to the ACP protocol.

See https://docs.claude.com/en/api/agent-sdk/typescript"
  (unless session-id
    (error ":session-id is required"))
  (unless model-id
    (error ":model-id is required"))
  `((:method . "session/set_model")
    (:params . ((sessionId . ,session-id)
                (modelId . ,model-id)))))

(cl-defun acp-make-session-set-config-option-request (&key session-id config-id value)
  "Instantiate a \"session/set_config_option\" request.

SESSION-ID is the ID of the session to change the config option for.
CONFIG-ID is the id of the configuration option to change.
VALUE is the new value, must correspond to one of the option's values.

See https://agentclientprotocol.com/protocol/session-config-options"
  (unless session-id
    (error ":session-id is required"))
  (unless config-id
    (error ":config-id is required"))
  (unless value
    (error ":value is required"))
  `((:method . "session/set_config_option")
    (:params . ((sessionId . ,session-id)
                (configId . ,config-id)
                (value . ,value)))))

(cl-defun acp-make-session-resume-request (&key session-id cwd mcp-servers meta system-prompt)
  "Instantiate a \"session/resume\" request.

SESSION-ID is the ID of the session to resume.
CWD is the current working directory for the resumed session.
MCP-SERVERS is an optional list of MCP servers to use.
META is an optional alist of metadata to pass to the agent.
SYSTEM-PROMPT is an optional string appended to the agent's default
system prompt.  Only send it if the agent advertises the
`sessionCapabilities.systemPrompt' capability.

This method resumes an existing session without returning previous messages
\(unlike `session/load').  Only available if the agent advertises the
`session.resume' capability.

Note: This is an unstable ACP feature.

See https://agentclientprotocol.com/rfds/session-resume."
  (unless session-id
    (error ":session-id is required"))
  (unless cwd
    (error ":cwd is required"))
  `((:method . "session/resume")
    (:params . ((sessionId . ,session-id)
                ;; directory-file-name removes any trailing /
                (cwd . ,(directory-file-name (expand-file-name cwd)))
                (mcpServers . ,(or mcp-servers []))
                ,@(when meta `((_meta . ,meta)))
                ,@(acp--make-system-prompt-param :system-prompt system-prompt)))))

(cl-defun acp-make-session-fork-request (&key session-id cursor-id cwd mcp-servers meta system-prompt)
  "Instantiate a \"session/fork\" request.

SESSION-ID is the ID of the session to fork from.
CURSOR-ID is an optional session cursor to fork at, as announced by a
\"cursor_update\" with the `fork' capability.  Without it, the whole
session is forked.
CWD is the current working directory for the forked session.
MCP-SERVERS is an optional list of MCP servers to use.
META is an optional alist of metadata to pass to the agent.
SYSTEM-PROMPT is an optional string appended to the agent's default
system prompt.  Only send it if the agent advertises the
`sessionCapabilities.systemPrompt' capability.

This method forks an existing session, creating a new session that
shares the conversation history of the original.  Only available if the
agent advertises the `session.fork' capability.

Note: This is an unstable ACP feature.

See https://agentclientprotocol.com/rfds/session-fork."
  (unless session-id
    (error ":session-id is required"))
  (unless cwd
    (error ":cwd is required"))
  `((:method . "session/fork")
    (:params . ((sessionId . ,session-id)
                ,@(when cursor-id `((cursorId . ,cursor-id)))
                ;; directory-file-name removes any trailing /
                (cwd . ,(directory-file-name (expand-file-name cwd)))
                (mcpServers . ,(or mcp-servers []))
                ,@(when meta `((_meta . ,meta)))
                ,@(acp--make-system-prompt-param :system-prompt system-prompt)))))

(cl-defun acp-make-session-list-request (&key cwd cursor)
  "Instantiate a \"session/list\" request.

CWD is an optional working directory used to filter sessions.
When omitted, list sessions across all working directories.
CURSOR is an optional opaque token, taken from the `nextCursor' of a
previous \"session/list\" response, requesting the page that follows it.
Omit it to request the first page.

  (acp-make-session-list-request :cwd \"/tmp/\")
  ;; => ((:method . \"session/list\")
  ;;     (:params (cwd . \"/tmp\")))

  (acp-make-session-list-request :cwd \"/tmp/\" :cursor \"page-2\")
  ;; => ((:method . \"session/list\")
  ;;     (:params (cwd . \"/tmp\") (cursor . \"page-2\")))

Note: This is an unstable ACP feature.

See https://agentclientprotocol.com/rfds/session-list."
  `((:method . "session/list")
    (:params . ,(or (append
                     (when cwd
                       `((cwd . ,(directory-file-name (expand-file-name cwd)))))
                     (when cursor `((cursor . ,cursor))))
                    (make-hash-table)))))

(cl-defun acp-make-session-load-request (&key session-id cwd mcp-servers meta system-prompt)
  "Instantiate a \"session/load\" request.

SESSION-ID is the ID of the session to load.
CWD is the current working directory for the loaded session.
MCP-SERVERS is an optional list of MCP servers to use.
META is an optional alist of metadata to pass to the agent.
SYSTEM-PROMPT is an optional string appended to the agent's default
system prompt.  Only send it if the agent advertises the
`sessionCapabilities.systemPrompt' capability.

See https://agentclientprotocol.com/protocol/schema#session-load."
  (unless session-id
    (error ":session-id is required"))
  (unless cwd
    (error ":cwd is required"))
  `((:method . "session/load")
    (:params . ((sessionId . ,session-id)
                ;; directory-file-name removes any trailing /
                (cwd . ,(directory-file-name (expand-file-name cwd)))
                (mcpServers . ,(or mcp-servers []))
                ,@(when meta `((_meta . ,meta)))
                ,@(acp--make-system-prompt-param :system-prompt system-prompt)))))

(cl-defun acp-make-session-delete-request (&key session-id)
  "Instantiate a \"session/delete\" request.

SESSION-ID is the ID of the session to delete.

Note: This is an unstable ACP feature.

See https://agentclientprotocol.com/rfds/session-delete."
  (unless session-id
    (error ":session-id is required"))
  `((:method . "session/delete")
    (:params . ((sessionId . ,session-id)))))

(cl-defun acp-make-session-set-title-request (&key session-id title)
  "Instantiate a \"session/set_title\" request.

SESSION-ID is the ID of the session to rename.
TITLE is the new title for the session.

The response carries the title the agent stored, which may be a
normalized form of TITLE.  Only available if the agent advertises the
`sessionCapabilities.title' capability.

Note: This is an unstable ACP feature.

See https://agentclientprotocol.com/rfds/session-set-title."
  (unless session-id
    (error ":session-id is required"))
  (unless title
    (error ":title is required"))
  `((:method . "session/set_title")
    (:params . ((sessionId . ,session-id)
                (title . ,title)))))

(cl-defun acp-make-session-request-permission-response (&key request-id option-id cancelled)
  "Instantiate a \"session/request_permission\" response.

REQUEST-ID is the ID of the request this is a response to.
OPTION-ID is the ID of the option selected by the user.
CANCELLED is non-nil if the response represents a cancelled request.

See https://agentclientprotocol.com/protocol/schema#requestpermissionresponse."
  (unless request-id
    (error ":request-id is required"))
  (when (and option-id cancelled)
    (error "Choose :option-id or :cancelled Not both"))
  (unless (or option-id cancelled)
    (error "Must specify either :option-id or :cancelled"))
  `((:request-id . ,request-id)
    (:result . ((outcome . ,(if cancelled
                                 '((outcome . "cancelled"))
                               `((outcome . "selected")
                                 (optionId . ,option-id))))))))

(cl-defun acp-make-fs-read-text-file-response (&key request-id content error)
  "Instantiate a \"fs/read_text_file\" response.

REQUEST-ID is the ID of the request this is a response to.
Provide either CONTENT (the file content as a string) or ERROR,
but not both.

See https://agentclientprotocol.com/protocol/schema#readtextfileresponse."
  (unless request-id
    (error ":request-id is required"))
  (cond
   ((and content error)
    (error "Either :content or :error but not both"))
   (error
    `((:request-id . ,request-id)
      (:error . ,error)))
   (content
    `((:request-id . ,request-id)
      (:result . ((content . ,content)))))
   (t
    (error "Either :content or :error is required"))))

(cl-defun acp-make-fs-write-text-file-response (&key request-id error)
  "Instantiate a \"fs/write_text_file\" response.

REQUEST-ID is the ID of the request this is a response to.
ERROR is an optional error object if the write operation failed.

See https://agentclientprotocol.com/protocol/schema#writetextfileresponse."
  (unless request-id
    (error ":request-id is required"))
  (if error
      `((:request-id . ,request-id)
        (:error . ,error))
    `((:request-id . ,request-id)
      (:result . nil))))

(cl-defun acp-make-error (&key code message data)
  "Create a JSON-RPC error object.

CODE is the error code.
MESSAGE is a string providing a short description of the error.
DATA is an optional value that contains additional information.

See https://www.jsonrpc.org/specification#error_object."
  (unless code
    (error ":code is required"))
  (unless message
    (error ":message is required"))
  (let ((error `((code . ,code)
                 (message . ,message))))
    (when data
      (nconc error `((data . ,data))))
    error))

(cl-defun acp-make-session-cancel-notification (&key session-id reason)
  "Instantiate a \"session/cancel\" request.

SESSION-ID is the ID of the session to cancel.
REASON is an optional string explaining the reason for cancellation.

See https://agentclientprotocol.com/protocol/schema#cancelnotification."
  (unless session-id
    (error ":session-id is required"))
  `((:method . "session/cancel")
    (:params . ((sessionId . ,session-id)
                ,@(when reason `((reason . ,reason)))))))

(cl-defun acp--request-resolver (&key client id)
  "Resolve CLIENT request with ID to a handler."
  (map-nested-elt client `(:pending-requests ,id)))

(cl-defun acp--make-message (&key json object)
  "Create message with JSON and OBJECT."
  (list (cons :object object)
        (cons :json json)))

(cl-defun acp--route-incoming-message (&key client message on-notification on-request)
  "Parse CLIENT's incoming MESSAGE with json/object and route accordingly.

ON-NOTIFICATION is of the form (lambda (notification))
ON-REQUEST is of the form (lambda (request))."
  (unless message
    (error ":object is required"))
  (unless on-notification
    (error ":on-notification is required"))
  (unless on-request
    (error ":on-request is required"))
  (let-alist (map-elt message :object)
    (or
     ;; Method request result (success)
     (when-let* ((incoming-response (and .id
                                         ;; Must check against key and not value because
                                         ;; nil result is valid also.
                                         (map-contains-key (map-elt message :object) 'result)
                                         (funcall (map-elt client :request-resolver)
                                                  :client client :id .id))))
       (acp--log client nil "↳ Routing as response (result)")
       (acp--log-traffic client 'incoming 'response message)
       (map-put! client :pending-requests (map-delete (map-elt client :pending-requests) .id))
       (if (map-elt incoming-response :on-success)
           (with-temp-buffer ;; Fallback to a temp buffer
             (with-current-buffer (or (map-elt incoming-response :buffer)
                                      (map-elt client :context-buffer)
                                      (current-buffer))
               ;; Contained: an erroring callback would otherwise unwind out
               ;; of the timer draining the message queue, leaving it flagged
               ;; busy so no later message is ever routed.
               (condition-case-unless-debug err
                   (funcall (map-elt incoming-response :on-success) .result)
                 (error
                  (acp--log client "RESPONSE HANDLER ERROR"
                            "Failed with error: %S" err)
                  (acp--fail-handled-response :client client
                                              :incoming-response incoming-response
                                              :message message
                                              :err err)))))
         ;; TODO: Consolidate serialization.
         (acp--log client nil "Unhandled result:\n\n%s" message))
       t)

     ;; Method request result (failure)
     (when-let* ((incoming-response (and .error .id
                                         (funcall (map-elt client :request-resolver)
                                                  :client client :id .id))))
       (acp--log client nil "↳ Routing as response (error)")
       (acp--log-traffic client 'incoming 'response message)
       (map-put! client :pending-requests (map-delete (map-elt client :pending-requests) .id))
       (if (map-elt incoming-response :on-failure)
           (acp--call-request-failure
            :client client
            :incoming-response incoming-response
            :error-data .error
            :message message)
         (acp--log client nil "Unhandled error:\n\n%s" message))
       t)

     ;; Incoming method request
     (when (and .method .id)
       (acp--log client nil "↳ Routing as incoming request")
       (acp--log-traffic client 'incoming 'request message)
       (when on-request
         (funcall on-request (map-elt message :object)))
       t)

     ;; Incoming notification
     (when (not .id)
       (acp--log client nil "↳ Routing as notification")
       (acp--log-traffic client 'incoming 'notification message)
       (when on-notification
         (funcall on-notification (map-elt message :object)))
       t)

     ;; Unrecognized
     (when t
       (acp--log client nil "↳ Routing undefined (could not recognize)\n\n%s" (map-elt message :object))
       (acp--log-traffic client 'incoming 'unknown message)))))

(cl-defun acp--route-stderr-line (&key client line)
  "Notify CLIENT's error handlers about stderr LINE.

LINE keeps its trailing newline (absent only for a final line flushed
at exit), so concatenating every message reconstructs stderr.
Whitespace-only lines are routed too, for the same reason.

For example, stderr \"one\\n\\ntwo\" is routed as three calls, with
LINE \"one\\n\", \"\\n\", and \"two\" (the last at exit)."
  (let ((std-error (or (acp--parse-stderr-api-error line)
                       (acp--make-internal-error line))))
    (acp--log client "API-ERROR" "%s" (string-trim line))
    (dolist (handler (map-elt client :error-handlers))
      ;; Contained: an erroring handler would otherwise make Emacs
      ;; clear `after-change-functions', silencing stderr for the rest
      ;; of the session, or abort the sentinel's cleanup.
      (condition-case-unless-debug err
          (funcall handler std-error)
        (error
         (acp--log client "ERROR HANDLER ERROR"
                   "Failed with error: %S" err))))))

(cl-defun acp--parse-stderr-api-error (raw-output)
  "Parse RAW-OUTPUT, typically from stderr.

Returns non-nil if error was parseable."
  (when (string-match "Attempt \\([0-9]+\\) failed with status \\([0-9]+\\)\\. Retrying.*ApiError: \\({.*}\\)" raw-output)
    (let ((error-json (match-string 3 raw-output)))
      (condition-case nil
          (let-alist (acp--parse-json error-json)
            ;; Parse the inner JSON from the message field and return just the error part
            (condition-case nil
                (map-elt (acp--parse-json .error.message) 'error)
              (error nil)))
        (error nil)))))

(defun acp--format-log-message (label format-string &rest args)
  "Return a log message formatted like `acp--log'.
LABEL, FORMAT-STRING, and ARGS are passed to `format'."
  (unless format-string
    (error ":format-string is required"))
  (let ((body (apply #'format format-string args)))
    (if label
        (format "%s >\n\n%s\n\n" label body)
      (format "%s\n\n" body))))

(defun acp--insert-log-entry (label format-string &rest args)
  "Insert a log message at point and add a boundary marker.
LABEL, FORMAT-STRING, and ARGS are passed to `format'."
  (let ((entry-start (point)))
    (insert (apply #'acp--format-log-message label format-string args))
    (when (< entry-start (point))
      (add-text-properties entry-start (1+ entry-start)
                           '(acp-log-boundary t)))))

(defun acp--log (client label format-string &rest args)
  "Log CLIENT message using LABEL, FORMAT-STRING, and ARGS."
  (when acp-logging-enabled
    (let ((log-buffer (acp-logs-buffer :client client)))
      (with-current-buffer log-buffer
        (goto-char (point-max))
        (apply #'acp--insert-log-entry label format-string args))
      (acp--trim-log-buffer log-buffer))))

(defvar acp--log-buffer-max-bytes (* 100 1000 1000)
  "Maximum size of the log buffer in bytes.")

(defun acp--total-buffer-bytes (buffer)
  "Return the total number of bytes in BUFFER."
  (with-current-buffer buffer
    (save-restriction
      (widen)
      (1- (position-bytes (point-max))))))

(defun acp--trim-log-buffer (buffer &optional max-bytes)
  "Trim BUFFER to a maximum size in bytes at log message boundaries.
MAX-BYTES defaults to `acp--log-buffer-max-bytes'."
  (when (buffer-live-p buffer)
    (with-current-buffer buffer
      (save-excursion
        (let ((max-bytes (or max-bytes acp--log-buffer-max-bytes))
              (total-bytes (acp--total-buffer-bytes (current-buffer))))
          (when (< max-bytes total-bytes)
            (goto-char (byte-to-position (- total-bytes max-bytes)))
            (when (get-text-property (point) 'acp-log-boundary)
              (forward-char 1))
            (delete-region (point-min)
                           (next-single-property-change
                            (point) 'acp-log-boundary nil (point-max)))))))))

(defun acp--json-pretty-print (json)
  "Return a pretty-printed JSON string."
  (if acp-logging-enabled
      (with-temp-buffer
        (insert json)
        (json-pretty-print (point-min) (point-max))
        (buffer-string))
    json))

(defun acp--log-traffic (client direction kind message)
  "Log CLIENT traffic MESSAGE to \"*acp traffic*\" buffer.
KIND may be `request', `response', or `notification'.
DIRECTION is either `incoming' or `outgoing', OBJECT is the parsed object."
  (when acp-logging-enabled
    (acp-traffic-log-traffic
     :buffer (acp-traffic-buffer :client client)
     :direction direction :kind kind :message message)))

(defun acp--show-json-object (object)
  "Display OBJECT in a pretty-printed buffer."
  (let ((json-buffer (get-buffer-create "*acp object*")))
    (with-current-buffer json-buffer
      (read-only-mode -1)
      (erase-buffer)
      (insert (json-encode object))
      (json-pretty-print-buffer)
      (goto-char (point-min))
      (read-only-mode 1))
    (display-buffer json-buffer)))

(cl-defun acp-reset-logs (&key client)
  "Reset CLIENT log buffers."
  (with-current-buffer (acp-logs-buffer :client client)
    (erase-buffer))
  (with-current-buffer (acp-traffic-buffer :client client)
    (erase-buffer)))

(defun acp--logs-buffer-name (client)
  "Return the name of CLIENT logs buffer, whether or not it exists."
  (format "*acp-(%s)-%s log*"
          (map-elt client :command)
          (map-elt client :instance-count)))

(defun acp--traffic-buffer-name (client)
  "Return the name of CLIENT traffic buffer, whether or not it exists."
  (format "*acp-(%s)-%s traffic*"
          (map-elt client :command)
          (map-elt client :instance-count)))

(cl-defun acp-logs-buffer (&key client)
  "Get CLIENT logs buffer, creating it when missing."
  (if-let* ((name (acp--logs-buffer-name client))
            (buffer (get-buffer name)))
      buffer
    (with-current-buffer (get-buffer-create name)
      (buffer-disable-undo)
      (current-buffer))))

(cl-defun acp-traffic-buffer (&key client)
  "Get CLIENT traffic buffer, creating it when missing."
  (acp-traffic-get-buffer :named (acp--traffic-buffer-name client)))

(defun acp--increment-instance-count ()
  "Increment variable `acp-instance-count'."
  (if (= acp-instance-count most-positive-fixnum)
      (setq acp-instance-count 0)
    (setq acp-instance-count (1+ acp-instance-count))))

(defun acp--parse-json (json)
  "Parse JSON using a consistent configuration."
  (json-parse-string json :object-type 'alist :null-object nil :false-object nil))

(defun acp--serialize-json (object)
  "Serialize OBJECT to JSON using a consistent configuration."
  (concat (json-serialize object) "\n"))

(provide 'acp)

;;; acp.el ends here
