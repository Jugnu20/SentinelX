"use client";

import React, { useEffect, useRef, useState } from "react";
import { motion, AnimatePresence } from "framer-motion";
import { useWebSocket } from "@/contexts/WebSocketContext";
import type { SentinelEvent } from "@/types/events";
import { getCrisisIcon, formatRelativeTime } from "@/types/events";
import { MapPin } from "lucide-react";

interface IncidentTimelineProps {
    onSelectEvent: (event: SentinelEvent) => void;
}

export default function IncidentTimeline({ onSelectEvent }: IncidentTimelineProps) {
    const { events } = useWebSocket();
    const [isMounted, setIsMounted] = useState(false);
    const scrollRef = useRef<HTMLDivElement>(null);
    const last20 = events.slice(0, 20);

    useEffect(() => {
        setIsMounted(true);
    }, []);

    // Auto-scroll to top when new events arrive
    useEffect(() => {
        if (isMounted && scrollRef.current) {
            scrollRef.current.scrollTo({ top: 0, behavior: "smooth" });
        }
    }, [events.length, isMounted]);

    if (!isMounted) return null;

    return (
        <div className="flex h-full flex-col">
            {/* Header */}
            <div className="flex items-center justify-between border-b border-white/5 px-4 py-3">
                <h2 className="text-xs font-semibold uppercase tracking-widest text-[var(--text-secondary)]">
                    Incident Feed
                </h2>
                <span className="rounded-md bg-indigo-500/10 px-2 py-0.5 text-[10px] font-semibold text-indigo-300">
                    {last20.length} latest
                </span>
            </div>

            {/* Event list */}
            <div ref={scrollRef} className="timeline-mask flex-1 overflow-y-auto px-3 py-2">
                {last20.length === 0 ? (
                    <div className="flex h-full items-center justify-center">
                        <p className="text-xs text-[var(--text-muted)]">
                            Waiting for events…
                        </p>
                    </div>
                ) : (
                    <AnimatePresence initial={false}>
                        {last20.map((event, i) => (
                            <motion.button
                                key={event.event_id}
                                initial={{ opacity: 0, x: 20, height: 0 }}
                                animate={{ opacity: 1, x: 0, height: "auto" }}
                                exit={{ opacity: 0, x: -20, height: 0 }}
                                transition={{ duration: 0.3, delay: i === 0 ? 0.1 : 0 }}
                                onClick={() => onSelectEvent(event)}
                                className="group mb-2 w-full rounded-lg border border-transparent bg-[var(--bg-card)] p-3 text-left transition hover:border-white/10 hover:bg-[var(--bg-card-hover)]"
                            >
                                <div className="flex items-start gap-3">
                                    {/* Crisis icon */}
                                    <span className="mt-0.5 text-lg leading-none">
                                        {getCrisisIcon(event.crisis_type)}
                                    </span>

                                    <div className="min-w-0 flex-1">
                                        {/* Top row: type + severity badge */}
                                        <div className="flex items-center gap-2">
                                            <span className="truncate text-sm font-medium capitalize text-[var(--text-primary)]">
                                                {event.crisis_type.replace(/_/g, " ")}
                                            </span>
                                            <span className={`badge-severity badge-${event.severity} shrink-0`}>
                                                {event.severity}
                                            </span>
                                        </div>

                                        {/* Location */}
                                        {event.locations.length > 0 && (
                                            <div className="mt-1 flex items-center gap-1 text-[var(--text-muted)]">
                                                <MapPin className="h-3 w-3 shrink-0" />
                                                <span className="truncate text-xs">
                                                    {event.locations.join(", ")}
                                                </span>
                                            </div>
                                        )}

                                        {/* Timestamp */}
                                        <p className="mt-1 text-[10px] text-[var(--text-muted)]">
                                            {event.timestamp
                                                ? formatRelativeTime(event.timestamp)
                                                : "—"}
                                        </p>
                                    </div>
                                </div>
                            </motion.button>
                        ))}
                    </AnimatePresence>
                )}
            </div>
        </div>
    );
}
