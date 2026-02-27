"use client";

import { motion, AnimatePresence } from "framer-motion";
import { X, MapPin, Clock, AlertTriangle, BarChart3, Users, ShieldAlert } from "lucide-react";
import type { SentinelEvent, Severity } from "@/types/events";
import { getCrisisIcon, formatRelativeTime, SEVERITY_COLORS } from "@/types/events";

import { useEffect, useState } from "react";

interface EventSidebarProps {
    event: SentinelEvent | null;
    onClose: () => void;
}

export default function EventSidebar({ event, onClose }: EventSidebarProps) {
    const [isMounted, setIsMounted] = useState(false);

    useEffect(() => {
        setIsMounted(true);
    }, []);

    if (!isMounted) return null;

    return (
        <AnimatePresence>
            {event && (
                <motion.aside
                    key={event.event_id}
                    initial={{ x: -380, opacity: 0 }}
                    animate={{ x: 0, opacity: 1 }}
                    exit={{ x: -380, opacity: 0 }}
                    transition={{ type: "spring", stiffness: 300, damping: 30 }}
                    className="absolute left-0 top-0 z-30 flex h-full w-[360px] flex-col overflow-hidden"
                    style={{ background: "var(--bg-sidebar)", backdropFilter: "blur(24px)" }}
                >
                    {/* Header */}
                    <div className="flex items-center justify-between border-b border-white/5 px-5 py-4">
                        <div className="flex items-center gap-2">
                            <span className="text-2xl">{getCrisisIcon(event.crisis_type)}</span>
                            <div>
                                <p className="text-sm font-semibold capitalize text-[var(--text-primary)]">
                                    {event.crisis_type.replace(/_/g, " ")}
                                </p>
                                <span className={`badge-severity badge-${event.severity}`}>
                                    {event.severity}
                                </span>
                            </div>
                        </div>
                        <button
                            onClick={onClose}
                            className="rounded-lg p-1.5 text-[var(--text-muted)] transition hover:bg-white/5 hover:text-[var(--text-primary)]"
                        >
                            <X className="h-4 w-4" />
                        </button>
                    </div>

                    {/* Content */}
                    <div className="flex-1 overflow-y-auto px-5 py-4 space-y-5">
                        {/* Risk gauge */}
                        <div className="glass-card p-4">
                            <div className="mb-2 flex items-center justify-between">
                                <span className="flex items-center gap-1.5 text-xs font-medium text-[var(--text-secondary)]">
                                    <BarChart3 className="h-3.5 w-3.5" /> Risk Score
                                </span>
                                <span
                                    className="text-lg font-bold"
                                    style={{
                                        color:
                                            SEVERITY_COLORS[(event.severity as Severity) ?? "LOW"],
                                    }}
                                >
                                    {(event.risk_score * 100).toFixed(0)}%
                                </span>
                            </div>
                            <div className="h-2 w-full overflow-hidden rounded-full bg-white/5">
                                <motion.div
                                    className="h-full rounded-full"
                                    initial={{ width: 0 }}
                                    animate={{ width: `${event.risk_score * 100}%` }}
                                    transition={{ duration: 0.8, ease: "easeOut" }}
                                    style={{
                                        background: `linear-gradient(90deg, ${SEVERITY_COLORS.LOW
                                            }, ${SEVERITY_COLORS[(event.severity as Severity) ?? "LOW"]})`,
                                    }}
                                />
                            </div>
                        </div>

                        {/* Location */}
                        {event.locations.length > 0 && (
                            <div className="space-y-1.5">
                                <span className="flex items-center gap-1.5 text-xs font-medium text-[var(--text-secondary)]">
                                    <MapPin className="h-3.5 w-3.5" /> Location
                                </span>
                                <div className="flex flex-wrap gap-1.5">
                                    {event.locations.map((loc) => (
                                        <span
                                            key={loc}
                                            className="rounded-md bg-white/5 px-2 py-1 text-xs text-[var(--text-primary)]"
                                        >
                                            {loc}
                                        </span>
                                    ))}
                                </div>
                            </div>
                        )}

                        {/* Coordinates */}
                        {event.lat && event.lng && (
                            <div className="space-y-1.5">
                                <span className="flex items-center gap-1.5 text-xs font-medium text-[var(--text-secondary)]">
                                    Coordinates
                                </span>
                                <p className="font-mono text-xs text-[var(--text-muted)]">
                                    {event.lat.toFixed(4)}, {event.lng.toFixed(4)}
                                </p>
                            </div>
                        )}

                        {/* Timestamp */}
                        <div className="space-y-1.5">
                            <span className="flex items-center gap-1.5 text-xs font-medium text-[var(--text-secondary)]">
                                <Clock className="h-3.5 w-3.5" /> Timestamp
                            </span>
                            <p className="text-xs text-[var(--text-primary)]">
                                {event.timestamp
                                    ? new Date(event.timestamp).toLocaleString()
                                    : "Unknown"}
                            </p>
                            {event.timestamp && (
                                <p className="text-xs text-[var(--text-muted)]">
                                    {formatRelativeTime(event.timestamp)}
                                </p>
                            )}
                        </div>

                        {/* Source count */}
                        <div className="space-y-1.5">
                            <span className="flex items-center gap-1.5 text-xs font-medium text-[var(--text-secondary)]">
                                <Users className="h-3.5 w-3.5" /> Source Corroboration
                            </span>
                            <p className="text-xs text-[var(--text-primary)]">
                                {event.source_count} source{event.source_count !== 1 ? "s" : ""}
                            </p>
                        </div>

                        {/* Misinformation flag */}
                        {event.misinfo_flagged && (
                            <div className="glass-card flex items-center gap-2 border-orange-500/20 bg-orange-500/5 p-3">
                                <AlertTriangle className="h-4 w-4 shrink-0 text-orange-400" />
                                <p className="text-xs text-orange-300">
                                    This event has been flagged for potential misinformation.
                                </p>
                            </div>
                        )}

                        {/* AI Summary */}
                        {event.summary && (
                            <div className="space-y-1.5">
                                <span className="flex items-center gap-1.5 text-xs font-medium text-[var(--text-secondary)]">
                                    <ShieldAlert className="h-3.5 w-3.5" /> AI Summary
                                </span>
                                <div className="glass-card p-3">
                                    <p className="text-sm leading-relaxed text-[var(--text-primary)]">
                                        {event.summary}
                                    </p>
                                </div>
                            </div>
                        )}
                    </div>

                    {/* Footer */}
                    <div className="border-t border-white/5 px-5 py-3">
                        <p className="text-center text-[10px] text-[var(--text-muted)]">
                            Event ID: {event.event_id}
                        </p>
                    </div>
                </motion.aside>
            )}
        </AnimatePresence>
    );
}
