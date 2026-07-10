/**
 * FastSocket JavaScript Client
 *
 * SignalR-aligned real-time client for browser and Node.js.
 * Features automatic reconnect with exponential backoff, keep-alive pings,
 * and typed method invocations with the SignalR Hub Protocol.
 */

class HubConnection {
    /**
     * Create a HubConnection.
     * @param {string} url - The hub URL (e.g. "/chat" or "http://localhost:8000/chat")
     * @param {Object} options - Configuration options
     * @param {boolean} [options.reconnect=true] - Enable automatic reconnect
     * @param {number} [options.pingInterval=15000] - Ping interval in milliseconds
     * @param {string|Function} [options.token] - JWT token or async getter function
     * @param {boolean} [options.withCredentials=false] - Send cookies with connection (for cookie-based JWT)
     * @param {Function} [options.WebSocket] - Custom WebSocket constructor (useful in Node.js)
     * @param {number} [options.invocationTimeout=30000] - Timeout for invoke() calls in ms
     * @param {number} [options.maxReconnectAttempts=Infinity] - Max reconnect attempts
     */
    constructor(url, options = {}) {
        this.url = url;
        this.options = Object.assign({
            reconnect: true,
            pingInterval: 15000,
            invocationTimeout: 30000,
            maxReconnectAttempts: Infinity,
            withCredentials: false
        }, options);

        this.socket = null;
        this.connectionId = null;
        this._handlers = {};
        this._pendingInvocations = {};
        this._pingTimer = null;
        this._reconnectTimer = null;
        this._reconnectAttempt = 0;
        this._stopping = false;
        this._connected = false;
        this._joinedGroups = new Set();
        this._handshakeResolve = null;
        this._handshakeReject = null;

        // Lifecycle event callbacks
        this._onClose = null;
        this._onReconnecting = null;
        this._onReconnected = null;
    }

    // --- Lifecycle Events ---

    /**
     * Register a callback for when the connection is closed.
     * @param {Function} callback - Called with (error?: Error)
     */
    onClose(callback) { this._onClose = callback; return this; }

    /**
     * Register a callback for when reconnection starts.
     * @param {Function} callback - Called with (attempt: number)
     */
    onReconnecting(callback) { this._onReconnecting = callback; return this; }

    /**
     * Register a callback for when reconnection succeeds.
     * @param {Function} callback - Called with (connectionId: string)
     */
    onReconnected(callback) { this._onReconnected = callback; return this; }

    // --- Connection Management ---

    /**
     * Start the WebSocket connection and perform the SignalR handshake.
     * @returns {Promise<void>}
     */
    async start() {
        this._stopping = false;
        return new Promise(async (resolve, reject) => {
            try {
                const wsUrl = await this._buildUrl();
                const WS = this.options.WebSocket || (typeof window !== "undefined" ? window.WebSocket : global.WebSocket);
                if (!WS) {
                    throw new Error("WebSocket implementation not found. In Node.js, pass a WebSocket constructor via options.WebSocket.");
                }

                const socket = new WS(wsUrl);
                this.socket = socket;

                const handshakeTimeout = setTimeout(() => {
                    if (this._handshakeReject) {
                        this._handshakeReject(new Error("Handshake timed out after 5 seconds"));
                        this._handshakeResolve = null;
                        this._handshakeReject = null;
                    }
                }, 5000);

                const onOpen = () => {
                    socket.removeEventListener("open", onOpen);
                    socket.removeEventListener("error", onError);

                    // Send SignalR handshake request
                    try {
                        socket.send(JSON.stringify({ protocol: "json", version: 1 }));
                    } catch (err) {
                        clearTimeout(handshakeTimeout);
                        reject(err);
                        return;
                    }

                    this._handshakeResolve = () => {
                        clearTimeout(handshakeTimeout);
                        this._connected = true;
                        this._reconnectAttempt = 0;
                        this._startPingLoop();

                        if (this._reconnectAttempt === 0 && this._onReconnected) {
                            // Only fire on actual reconnects, not first connect
                        }

                        resolve();
                    };
                    this._handshakeReject = (err) => {
                        clearTimeout(handshakeTimeout);
                        reject(err);
                    };
                };

                const onError = (err) => {
                    socket.removeEventListener("open", onOpen);
                    socket.removeEventListener("error", onError);
                    clearTimeout(handshakeTimeout);
                    reject(err || new Error("Failed to connect to FastSocket Hub"));
                };

                socket.addEventListener("open", onOpen);
                socket.addEventListener("error", onError);
                socket.addEventListener("message", (event) => this._handleMessage(event));
                socket.addEventListener("close", (event) => this._handleClose(event));
            } catch (err) {
                reject(err);
            }
        });
    }

    /**
     * Stop the connection gracefully.
     * @returns {Promise<void>}
     */
    async stop() {
        this._stopping = true;
        this._connected = false;
        this._stopPingLoop();
        if (this._reconnectTimer) {
            clearTimeout(this._reconnectTimer);
            this._reconnectTimer = null;
        }
        for (const id in this._pendingInvocations) {
            this._pendingInvocations[id].reject(new Error("Connection stopped"));
            clearTimeout(this._pendingInvocations[id].timer);
            delete this._pendingInvocations[id];
        }
        if (this.socket) {
            try {
                this.socket.close(1000, "Client stopped");
            } catch (e) { /* ignore */ }
            this.socket = null;
        }
    }

    // --- Messaging ---

    /**
     * Invoke a Hub method on the server and wait for a result (blocking).
     * @param {string} method - The target method name (e.g. "SendMessage")
     * @param {...any} args - Arguments to pass to the method
     * @returns {Promise<any>} The result from the server
     */
    async invoke(method, ...args) {
        if (!this._connected || !this.socket || this.socket.readyState !== 1) {
            throw new Error("Cannot invoke method while connection is not open.");
        }

        const invocationId = this._generateId();
        const payload = {
            type: 1,  // Invocation
            target: method,
            arguments: args,
            invocationId: invocationId
        };

        return new Promise((resolve, reject) => {
            const timer = setTimeout(() => {
                if (this._pendingInvocations[invocationId]) {
                    delete this._pendingInvocations[invocationId];
                    reject(new Error(`Invocation '${method}' timed out after ${this.options.invocationTimeout}ms`));
                }
            }, this.options.invocationTimeout);

            this._pendingInvocations[invocationId] = { resolve, reject, timer };
            try {
                this.socket.send(JSON.stringify(payload));
            } catch (err) {
                clearTimeout(timer);
                delete this._pendingInvocations[invocationId];
                reject(err);
            }
        });
    }

    /**
     * Send a fire-and-forget invocation to the server (non-blocking, no result).
     * @param {string} method - The target method name
     * @param {...any} args - Arguments to pass
     */
    send(method, ...args) {
        if (!this._connected || !this.socket || this.socket.readyState !== 1) {
            throw new Error("Cannot send while connection is not open.");
        }
        const payload = {
            type: 1,  // Invocation
            target: method,
            arguments: args
        };
        this.socket.send(JSON.stringify(payload));
    }

    /**
     * Register a callback for a server-to-client invocation.
     * @param {string} target - Target name (e.g. "ReceiveMessage")
     * @param {Function} callback - Callback function receiving the arguments
     */
    on(target, callback) {
        if (!this._handlers[target]) {
            this._handlers[target] = [];
        }
        this._handlers[target].push(callback);
    }

    /**
     * Unregister a callback or all callbacks for a target.
     * @param {string} target - Target name
     * @param {Function} [callback] - Specific callback to remove
     */
    off(target, callback) {
        if (!this._handlers[target]) return;
        if (!callback) {
            delete this._handlers[target];
        } else {
            this._handlers[target] = this._handlers[target].filter(cb => cb !== callback);
        }
    }

    // --- Internal Message Handling ---

    /** @private */
    _handleMessage(event) {
        let message;
        try {
            message = JSON.parse(event.data);
        } catch (e) {
            return;
        }

        if (!message) return;

        // Handshake response: {} or {"error": "..."}
        // Handshake response has no "type" field
        if (message.type === undefined || message.type === null) {
            if (message.error) {
                if (this._handshakeReject) {
                    this._handshakeReject(new Error("Handshake failed: " + message.error));
                    this._handshakeResolve = null;
                    this._handshakeReject = null;
                }
            } else {
                // Successful handshake: {}
                if (this._handshakeResolve) {
                    this._handshakeResolve();
                    this._handshakeResolve = null;
                    this._handshakeReject = null;
                }
            }
            return;
        }

        switch (message.type) {
            case 1: // Invocation (server-to-client)
                this._handleInvocation(message);
                break;
            case 3: // Completion
                this._handleCompletion(message);
                break;
            case 6: // Ping
                // SignalR ping is one-way, no response needed
                break;
            case 7: // Close
                this._handleCloseMessage(message);
                break;
        }
    }

    /** @private */
    _handleInvocation(message) {
        const target = message.target;
        const args = Array.isArray(message.arguments) ? message.arguments : [message.arguments];
        const callbacks = this._handlers[target];
        if (callbacks) {
            callbacks.forEach(cb => {
                try {
                    if (args.length === 1) {
                        cb(args[0]);
                    } else {
                        cb(...args);
                    }
                } catch (err) {
                    console.error(`Error in handler for '${target}':`, err);
                }
            });
        }
    }

    /** @private */
    _handleCompletion(message) {
        const invocationId = message.invocationId;
        const pending = this._pendingInvocations[invocationId];
        if (!pending) return;

        clearTimeout(pending.timer);
        delete this._pendingInvocations[invocationId];

        if (message.error) {
            pending.reject(new Error(message.error));
        } else {
            pending.resolve(message.result);
        }
    }

    /** @private */
    _handleCloseMessage(message) {
        if (message.allowReconnect) {
            // Server indicated reconnect is allowed
            this._connected = false;
            this._stopPingLoop();
            if (this.socket) {
                try { this.socket.close(1000); } catch (e) { /* ignore */ }
            }
            // _handleClose will trigger reconnect
        } else {
            // Server wants us to stop
            this._stopping = true;
            this._connected = false;
            this._stopPingLoop();
            if (this._onClose) {
                this._onClose(message.error ? new Error(message.error) : null);
            }
        }
    }

    // --- Connection Close & Reconnect ---

    /** @private */
    _handleClose(event) {
        this._connected = false;
        this._stopPingLoop();

        for (const id in this._pendingInvocations) {
            this._pendingInvocations[id].reject(new Error("Connection closed"));
            clearTimeout(this._pendingInvocations[id].timer);
            delete this._pendingInvocations[id];
        }

        if (this._stopping || !this.options.reconnect) {
            if (this._onClose) {
                this._onClose(null);
            }
            return;
        }

        if (this._reconnectAttempt < this.options.maxReconnectAttempts) {
            this._reconnectAttempt++;
            const delay = Math.min(1000 * Math.pow(1.5, this._reconnectAttempt - 1), 30000);

            if (this._onReconnecting) {
                this._onReconnecting(this._reconnectAttempt);
            }

            this._reconnectTimer = setTimeout(async () => {
                try {
                    await this.start();
                    if (this._onReconnected) {
                        this._onReconnected(this.connectionId);
                    }
                } catch (e) {
                    this._handleClose(event);
                }
            }, delay);
        } else {
            if (this._onClose) {
                this._onClose(new Error("Max reconnect attempts reached"));
            }
        }
    }

    // --- Keep-Alive ---

    /** @private */
    _startPingLoop() {
        this._stopPingLoop();
        if (this.options.pingInterval > 0) {
            this._pingTimer = setInterval(() => {
                if (this._connected && this.socket && this.socket.readyState === 1) {
                    try {
                        this.socket.send(JSON.stringify({ type: 6 }));
                    } catch (e) { /* ignore */ }
                }
            }, this.options.pingInterval);
        }
    }

    /** @private */
    _stopPingLoop() {
        if (this._pingTimer) {
            clearInterval(this._pingTimer);
            this._pingTimer = null;
        }
    }

    // --- URL Building ---

    /** @private */
    async _buildUrl() {
        let url = this.url;
        if (!url.startsWith("ws://") && !url.startsWith("wss://")) {
            if (typeof window !== "undefined" && window.location) {
                const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
                const host = window.location.host;
                url = url.startsWith("/")
                    ? `${protocol}//${host}${url}`
                    : `${protocol}//${host}/${url}`;
            } else {
                if (url.startsWith("http://")) {
                    url = url.replace("http://", "ws://");
                } else if (url.startsWith("https://")) {
                    url = url.replace("https://", "wss://");
                } else {
                    url = `ws://localhost:8000${url.startsWith("/") ? "" : "/"}${url}`;
                }
            }
        }

        const params = new URLSearchParams();

        // Token-based auth: append token as query param
        if (this.options.token && !this.options.withCredentials) {
            const tokenVal = typeof this.options.token === "function"
                ? await this.options.token()
                : this.options.token;
            if (tokenVal) params.append("token", tokenVal);
        }

        // Reconnect: pass previously joined groups
        if (this._joinedGroups && this._joinedGroups.size > 0) {
            params.append("reconnect_groups", Array.from(this._joinedGroups).join(","));
        }

        const queryString = params.toString();
        if (queryString) {
            url += (url.includes("?") ? "&" : "?") + queryString;
        }
        return url;
    }

    // --- Utilities ---

    /** @private */
    _generateId() {
        return Math.random().toString(36).substring(2, 11) + Date.now().toString(36);
    }
}

if (typeof module !== "undefined" && module.exports) {
    module.exports = { HubConnection };
} else if (typeof window !== "undefined") {
    window.HubConnection = HubConnection;
}
