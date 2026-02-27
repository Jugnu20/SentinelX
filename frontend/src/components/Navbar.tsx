"use client";

import { useWebSocket } from "@/contexts/WebSocketContext";
import { SEVERITY_ORDER, type Severity } from "@/types/events";
import { Activity, Radio, Shield } from "lucide-react";
import { motion, AnimatePresence } from "framer-motion";
import { useEffect, useState } from "react";

const SEVERITY_LABELS: Record<Severity, string> = {
    LOW: "All Clear",
    MEDIUM: "Elevated",
    HIGH: "High Alert",
    CRITICAL: "Critical",
};

export default function Navbar() {
    const { events, isConnected, eventCount } = useWebSocket();
    const [displayCount, setDisplayCount] = useState(0);
    const [isMounted, setIsMounted] = useState(false);

    useEffect(() => {
        setIsMounted(true);
    }, []);

    // Animate counter
    useEffect(() => {
        if (isMounted) {
            setDisplayCount(eventCount);
        }
    }, [eventCount, isMounted]);

    // Derive global severity — highest severity among the last 10 events
    const globalSeverity: Severity = events
        .slice(0, 10)
        .reduce<Severity>((max, e) => {
            const sev = (e.severity ?? "LOW") as Severity;
            return SEVERITY_ORDER[sev] > SEVERITY_ORDER[max] ? sev : max;
        }, "LOW");

    const severityColor = {
        LOW: "text-green-400",
        MEDIUM: "text-yellow-400",
        HIGH: "text-orange-400",
        CRITICAL: "text-red-400",
    }[globalSeverity];

    if (!isMounted) return null;

    return (
        <nav className="nav-glow relative z-50 flex h-14 items-center justify-between bg-[var(--bg-secondary)]/80 px-5 backdrop-blur-xl">
            {/* ── Brand ──────────────────────────────────────────────────────── */}
            <div className="flex items-center gap-3">
                <Shield className="h-6 w-6 text-indigo-400" />
                <span className="text-lg font-bold tracking-tight">
                    Sentinel<span className="text-indigo-400">X</span>
                </span>
                <span className="ml-2 hidden rounded-md bg-indigo-500/10 px-2 py-0.5 text-[10px] font-medium uppercase tracking-widest text-indigo-300 sm:inline-block">
                    Live
                </span>
            </div>

            {/* ── Right indicators ───────────────────────────────────────────── */}
            <div className="flex items-center gap-6">
                {/* Global severity */}
                <div className="flex items-center gap-2">
                    <Activity className={`h-4 w-4 ${severityColor}`} />
                    <span className={`text-xs font-semibold uppercase tracking-wide ${severityColor}`}>
                        {SEVERITY_LABELS[globalSeverity]}
                    </span>
                </div>

                {/* Event counter */}
                <div className="flex items-center gap-2 rounded-lg bg-[var(--bg-card)] px-3 py-1.5">
                    <Radio className="h-3.5 w-3.5 text-cyan-400" />
                    <AnimatePresence mode="popLayout">
                        <motion.span
                            key={displayCount}
                            initial={{ y: -10, opacity: 0 }}
                            animate={{ y: 0, opacity: 1 }}
                            exit={{ y: 10, opacity: 0 }}
                            transition={{ duration: 0.2 }}
                            className="text-sm font-mono font-semibold tabular-nums text-cyan-300"
                        >
                            {displayCount.toLocaleString()}
                        </motion.span>
                    </AnimatePresence>
                    <span className="text-[11px] text-[var(--text-muted)]">events</span>
                </div>

                {/* Connection status */}
                <div className="flex items-center gap-2">
                    <div className="relative flex h-2.5 w-2.5 items-center justify-center">
                        <span
                            className={`absolute inline-flex h-full w-full rounded-full ${isConnected ? "bg-green-400" : "bg-red-400"
                                }`}
                        />
                        <span
                            className={`pulse-dot ${isConnected ? "pulse-dot-green" : "pulse-dot-red"
                                } absolute inline-flex h-full w-full rounded-full`}
                        />
                    </div>
                    <span className="text-xs text-[var(--text-secondary)]">
                        {isConnected ? "Connected" : "Disconnected"}
                    </span>
                </div>
            </div>
        </nav>
    );
}
