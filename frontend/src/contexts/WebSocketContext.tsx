"use client";

import React, {
    createContext,
    useContext,
    useEffect,
    useRef,
    useState,
    useCallback,
    type ReactNode,
} from "react";
import type { SentinelEvent } from "@/types/events";

// ── Context shape ────────────────────────────────────────────────────────────

interface WebSocketContextValue {
    events: SentinelEvent[];
    isConnected: boolean;
    eventCount: number;
}

const WebSocketContext = createContext<WebSocketContextValue>({
    events: [],
    isConnected: false,
    eventCount: 0,
});

export const useWebSocket = () => useContext(WebSocketContext);

// ── Provider ─────────────────────────────────────────────────────────────────

const MAX_EVENTS = 100;
const WS_URL =
    process.env.NEXT_PUBLIC_WS_URL ?? "ws://127.0.0.1:8002/ws";

export function WebSocketProvider({ children }: { children: ReactNode }) {
    const [events, setEvents] = useState<SentinelEvent[]>([]);
    const [isConnected, setIsConnected] = useState(false);
    const [eventCount, setEventCount] = useState(0);

    const wsRef = useRef<WebSocket | null>(null);
    const reconnectTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
    const backoff = useRef(1000);

    const connect = useCallback(() => {
        // Don't reconnect if already connected
        if (wsRef.current?.readyState === WebSocket.OPEN) return;

        try {
            const ws = new WebSocket(WS_URL);
            wsRef.current = ws;

            ws.onopen = () => {
                setIsConnected(true);
                backoff.current = 1000; // reset backoff on successful connection
            };

            ws.onmessage = (msg) => {
                try {
                    const data: SentinelEvent = JSON.parse(msg.data);
                    setEvents((prev) => {
                        const next = [data, ...prev];
                        return next.length > MAX_EVENTS
                            ? next.slice(0, MAX_EVENTS)
                            : next;
                    });
                    setEventCount((c) => c + 1);
                } catch {
                    // Ignore malformed messages
                }
            };

            ws.onclose = () => {
                setIsConnected(false);
                wsRef.current = null;
                // Reconnect with exponential backoff (max 30s)
                reconnectTimer.current = setTimeout(() => {
                    backoff.current = Math.min(backoff.current * 2, 30_000);
                    connect();
                }, backoff.current);
            };

            ws.onerror = () => {
                ws.close();
            };
        } catch {
            // Connection failed — will retry via onclose
        }
    }, []);

    useEffect(() => {
        connect();
        return () => {
            clearTimeout(reconnectTimer.current);
            wsRef.current?.close();
        };
    }, [connect]);

    return (
        <WebSocketContext.Provider value={{ events, isConnected, eventCount }}>
            {children}
        </WebSocketContext.Provider>
    );
}
