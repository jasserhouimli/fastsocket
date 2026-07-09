/**
 * FastSocket JavaScript Client
 * 
 * SignalR-inspired, high-performance real-time client for browser and Node.js.
 * Features automatic reconnect with exponential backoff, ping/pong heartbeats, and typed invocations.
 */

class HubConnection {
    /**
     * Create a HubConnection.
     * @param {string} url - The hub URL (e.g. "/chat" or "http://localhost:8000/chat")
     * @param {Object} options - Configuration options
     * @param {boolean} [options.reconnect=true] - Enable automatic reconnect
     * @param {number} [options.pingInterval=15000] - Ping interval in milliseconds
     * @param {string|Function} [options.token] - Authentication token or getter function
     * @param {Function} [options.WebSocket] - Custom WebSocket constructor (useful in Node.js)
     */
    constructor(url, options = {}) {
        this.url = url;
        this.options = Object.assign({
            reconnect: true,
            pingInterval: 15000,
            maxReconnectAttempts: Infinity
        }, options);

        this.socket = null;
        this.connectionId = options.connectionId || this._generateId();
        this._handlers = {};
        this._pendingInvocations = {};
        this._pingTimer = null;
        this._reconnectTimer = null;
        this._reconnectAttempt = 0;
        this._stopping = false;
        this._connected = false;
        this._joinedGroups = new Set();
        this._handshakeResolve = null;
    }

    /**
     * Generate a unique connection ID.
     * @private
     */
    _generateId() {
        return "fs_" + Math.random().toString(36).substring(2, 11) + "_" + Date.now().toString(36);
    }

    /**
     * Start the WebSocket connection.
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

                const onOpen = () => {
                    this._connected = true;
                    this._reconnectAttempt = 0;
                    this._startPingLoop();
                    socket.removeEventListener("open", onOpen);
                    socket.removeEventListener("error", onError);
                    
                    this._handshakeResolve = resolve;
                    setTimeout(() => {
                        if (this._handshakeResolve) {
                            this._handshakeResolve();
                            this._handshakeResolve = null;
                        }
                    }, 1000);
                };

                const onError = (err) => {
                    socket.removeEventListener("open", onOpen);
                    socket.removeEventListener("error", onError);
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
     * Stop the WebSocket connection and cancel reconnect loops.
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
            } catch (e) {}
            this.socket = null;
        }
    }

    /**
     * Invoke a Hub method on the server.
     * @param {string} method - The method name (e.g. "SendMessage")
     * @param {...any} args - Arguments to pass to the method
     * @returns {Promise<any>}
     */
    async invoke(method, ...args) {
        if (!this._connected || !this.socket || this.socket.readyState !== 1) {
            throw new Error("Cannot invoke method while connection is not open.");
        }

        const invocationId = Math.random().toString(36).substring(2, 11);
        const payload = {
            type: "invoke",
            method: method,
            arguments: args,
            invocation_id: invocationId
        };

        return new Promise((resolve, reject) => {
            const timer = setTimeout(() => {
                if (this._pendingInvocations[invocationId]) {
                    delete this._pendingInvocations[invocationId];
                    reject(new Error(`Invocation '${method}' timed out after 30 seconds`));
                }
            }, 30000);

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
     * Register a callback for a server-side event.
     * @param {string} event - Event name (e.g. "ReceiveMessage")
     * @param {Function} callback - Callback function receiving event arguments
     */
    on(event, callback) {
        if (!this._handlers[event]) {
            this._handlers[event] = [];
        }
        this._handlers[event].push(callback);
    }

    /**
     * Unregister a callback or all callbacks for an event.
     * @param {string} event - Event name
     * @param {Function} [callback] - Specific callback to remove
     */
    off(event, callback) {
        if (!this._handlers[event]) return;
        if (!callback) {
            delete this._handlers[event];
        } else {
            this._handlers[event] = this._handlers[event].filter(cb => cb !== callback);
        }
    }

    /**
     * Internal: Handle incoming WebSocket message.
     * @private
     */
    _handleMessage(event) {
        let message;
        try {
            message = JSON.parse(event.data);
        } catch (e) {
            return;
        }

        if (!message || !message.type) return;

        if (message.type === "handshake" || message.type === "connected") {
            if (message.connection_id) {
                this.connectionId = message.connection_id;
            }
            if (this._handshakeResolve) {
                this._handshakeResolve();
                this._handshakeResolve = null;
            }
            return;
        }

        if (message.type === "ping") {
            try {
                this.socket.send(JSON.stringify({ type: "pong" }));
            } catch (e) {}
            return;
        } else if (message.type === "pong") {
            return;
        } else if (message.type === "event") {
            const eventName = message.event;
            const args = Array.isArray(message.arguments) ? message.arguments : [message.arguments];
            const callbacks = this._handlers[eventName];
            if (callbacks) {
                callbacks.forEach(cb => {
                    try {
                        if (args.length === 1) {
                            cb(args[0]);
                        } else {
                            cb(...args);
                        }
                    } catch (err) {
                        console.error(`Error in event handler for '${eventName}':`, err);
                    }
                });
            }
        } else if (message.type === "result") {
            const pending = this._pendingInvocations[message.invocation_id];
            if (pending) {
                clearTimeout(pending.timer);
                delete this._pendingInvocations[message.invocation_id];
                pending.resolve(message.result);
            }
        } else if (message.type === "error") {
            const pending = this._pendingInvocations[message.invocation_id];
            if (pending) {
                clearTimeout(pending.timer);
                delete this._pendingInvocations[message.invocation_id];
                pending.reject(new Error(message.error || "Server error"));
            } else {
                console.error("FastSocket Hub Error:", message.error);
            }
        }
    }

    /**
     * Internal: Handle connection close and trigger reconnection if enabled.
     * @private
     */
    _handleClose(event) {
        this._connected = false;
        this._stopPingLoop();

        for (const id in this._pendingInvocations) {
            this._pendingInvocations[id].reject(new Error("Connection closed abruptly"));
            clearTimeout(this._pendingInvocations[id].timer);
            delete this._pendingInvocations[id];
        }

        if (this._stopping || !this.options.reconnect) {
            return;
        }

        if (this._reconnectAttempt < this.options.maxReconnectAttempts) {
            this._reconnectAttempt++;
            const delay = Math.min(1000 * Math.pow(1.5, this._reconnectAttempt - 1), 30000);
            this._reconnectTimer = setTimeout(async () => {
                try {
                    await this.start();
                } catch (e) {
                    this._handleClose(event);
                }
            }, delay);
        }
    }

    /**
     * Internal: Start periodic ping check to keep connection alive.
     * @private
     */
    _startPingLoop() {
        this._stopPingLoop();
        if (this.options.pingInterval > 0) {
            this._pingTimer = setInterval(() => {
                if (this._connected && this.socket && this.socket.readyState === 1) {
                    try {
                        this.socket.send(JSON.stringify({ type: "ping" }));
                    } catch (e) {}
                }
            }, this.options.pingInterval);
        }
    }

    /**
     * Internal: Stop periodic ping loop.
     * @private
     */
    _stopPingLoop() {
        if (this._pingTimer) {
            clearInterval(this._pingTimer);
            this._pingTimer = null;
        }
    }

    /**
     * Internal: Build full WebSocket URL from url string and options.
     * @private
     */
    async _buildUrl() {
        let url = this.url;
        if (!url.startsWith("ws://") && !url.startsWith("wss://")) {
            if (typeof window !== "undefined" && window.location) {
                const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
                const host = window.location.host;
                if (url.startsWith("/")) {
                    url = `${protocol}//${host}${url}`;
                } else {
                    url = `${protocol}//${host}/${url}`;
                }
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
        if (this.options.token) {
            const tokenVal = typeof this.options.token === "function" ? await this.options.token() : this.options.token;
            if (tokenVal) params.append("token", tokenVal);
        }
        if (!this.connectionId) {
            this.connectionId = "conn_" + Math.random().toString(36).substring(2, 11) + "_" + Date.now().toString(36);
        }
        params.append("connection_id", this.connectionId);
        if (this._joinedGroups && this._joinedGroups.size > 0) {
            params.append("reconnect_groups", Array.from(this._joinedGroups).join(","));
        }

        const queryString = params.toString();
        if (queryString) {
            url += (url.includes("?") ? "&" : "?") + queryString;
        }
        return url;
    }
}

if (typeof module !== "undefined" && module.exports) {
    module.exports = { HubConnection };
} else if (typeof window !== "undefined") {
    window.HubConnection = HubConnection;
}
