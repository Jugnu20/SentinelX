"use client";

import { useEffect, useState, useCallback } from "react";
import { motion, AnimatePresence } from "framer-motion";
import { ChevronUp, ChevronDown, FileText, Globe2, Flame, RefreshCw } from "lucide-react";
import type { Briefing } from "@/types/events";
import { formatRelativeTime } from "@/types/events";

const API_BASE = process.env.NEXT_PUBLIC_API_URL ?? "http://127.0.0.1:8001";
const POLL_INTERVAL_MS = 10 * 60 * 1000; // 10 minutes

export default function BriefingPanel() {
    const [briefing, setBriefing] = useState<Briefing | null>(null);
    const [isMounted, setIsMounted] = useState(false);
    const [isExpanded, setIsExpanded] = useState(true);
    const [isLoading, setIsLoading] = useState(false);
    const [lastFetched, setLastFetched] = useState<Date | null>(null);
    const [ticker, setTicker] = useState("");

    useEffect(() => {
        setIsMounted(true);
    }, []);

    const fetchBriefing = useCallback(async () => {
        setIsLoading(true);
        try {
            const res = await fetch(`${API_BASE}/briefing/latest`);
            if (res.ok) {
                const data: Briefing = await res.json();
                setBriefing(data);
                setLastFetched(new Date());
            }
        } catch {
            // Silently fail — will retry on next poll
        } finally {
            setIsLoading(false);
        }
    }, []);

    // Initial fetch + polling
    useEffect(() => {
        fetchBriefing();
        const interval = setInterval(fetchBriefing, POLL_INTERVAL_MS);
        return () => clearInterval(interval);
    }, [fetchBriefing]);

    // Live ticker for "last updated"
    useEffect(() => {
        const tick = () => {
            if (briefing?.briefing_at) {
                setTicker(formatRelativeTime(briefing.briefing_at));
            } else if (lastFetched) {
                setTicker(formatRelativeTime(lastFetched.toISOString()));
            }
        };
        tick();
        const interval = setInterval(tick, 30_000);
        return () => clearInterval(interval);
    }, [briefing?.briefing_at, lastFetched]);

    if (!isMounted) return null;

    return (
        <div className="glass-card overflow-hidden border-t border-white/5">
            {/* Toggle bar */}
            <button
                onClick={() => setIsExpanded((v) => !v)}
                className="flex w-full items-center justify-between px-5 py-2.5 text-left transition hover:bg-white/[0.02]"
            >
                <div className="flex items-center gap-2">
                    <FileText className="h-4 w-4 text-indigo-400" />
                    <span className="text-xs font-semibold uppercase tracking-widest text-[var(--text-secondary)]">
                        Executive Briefing
                    </span>
                    {ticker && (
                        <span className="ml-2 text-[10px] text-[var(--text-muted)]">
                            Updated {ticker}
                        </span>
                    )}
                </div>
                <div className="flex items-center gap-2">
                    <button
                        onClick={(e) => {
                            e.stopPropagation();
                            fetchBriefing();
                        }}
                        className="rounded p-1 text-[var(--text-muted)] transition hover:bg-white/5 hover:text-[var(--text-primary)]"
                        title="Refresh"
                    >
                        <RefreshCw className={`h-3.5 w-3.5 ${isLoading ? "animate-spin" : ""}`} />
                    </button>
                    {isExpanded ? (
                        <ChevronDown className="h-4 w-4 text-[var(--text-muted)]" />
                    ) : (
                        <ChevronUp className="h-4 w-4 text-[var(--text-muted)]" />
                    )}
                </div>
            </button>

            {/* Collapsible body */}
            <AnimatePresence>
                {isExpanded && (
                    <motion.div
                        initial={{ height: 0, opacity: 0 }}
                        animate={{ height: "auto", opacity: 1 }}
                        exit={{ height: 0, opacity: 0 }}
                        transition={{ duration: 0.25 }}
                        className="overflow-hidden"
                    >
                        <div className="border-t border-white/5 px-5 py-4">
                            {!briefing || !briefing.briefing_at ? (
                                <p className="text-sm text-[var(--text-muted)]">
                                    No briefing available yet. The AI briefing generator publishes
                                    updates every 10 minutes.
                                </p>
                            ) : (
                                <div className="grid gap-4 lg:grid-cols-[1fr_auto]">
                                    {/* Summary text */}
                                    <div>
                                        <pre className="whitespace-pre-wrap font-sans text-sm leading-relaxed text-[var(--text-primary)]">
                                            {briefing.summary}
                                        </pre>
                                        <p className="mt-2 text-xs text-[var(--text-muted)]">
                                            Based on {briefing.event_count} monitored event
                                            {briefing.event_count !== 1 ? "s" : ""}.
                                        </p>
                                    </div>

                                    {/* Side chips: top crisis types + regions */}
                                    <div className="flex flex-col gap-3 lg:min-w-[180px]">
                                        {/* Crisis types */}
                                        {briefing.top_crisis_types &&
                                            Object.keys(briefing.top_crisis_types).length > 0 && (
                                                <div>
                                                    <span className="mb-1.5 flex items-center gap-1 text-[10px] font-semibold uppercase tracking-widest text-[var(--text-muted)]">
                                                        <Flame className="h-3 w-3" /> Top Threats
                                                    </span>
                                                    <div className="flex flex-wrap gap-1.5">
                                                        {Object.entries(briefing.top_crisis_types).map(
                                                            ([type, count]) => (
                                                                <span
                                                                    key={type}
                                                                    className="rounded-md bg-red-500/10 px-2 py-0.5 text-[11px] font-medium text-red-300"
                                                                >
                                                                    {type} ({count})
                                                                </span>
                                                            )
                                                        )}
                                                    </div>
                                                </div>
                                            )}

                                        {/* Regions */}
                                        {briefing.top_regions &&
                                            Object.keys(briefing.top_regions).length > 0 && (
                                                <div>
                                                    <span className="mb-1.5 flex items-center gap-1 text-[10px] font-semibold uppercase tracking-widest text-[var(--text-muted)]">
                                                        <Globe2 className="h-3 w-3" /> Hot Regions
                                                    </span>
                                                    <div className="flex flex-wrap gap-1.5">
                                                        {Object.entries(briefing.top_regions).map(
                                                            ([region, count]) => (
                                                                <span
                                                                    key={region}
                                                                    className="rounded-md bg-cyan-500/10 px-2 py-0.5 text-[11px] font-medium text-cyan-300"
                                                                >
                                                                    {region} ({count})
                                                                </span>
                                                            )
                                                        )}
                                                    </div>
                                                </div>
                                            )}
                                    </div>
                                </div>
                            )}
                        </div>
                    </motion.div>
                )}
            </AnimatePresence>
        </div>
    );
}
