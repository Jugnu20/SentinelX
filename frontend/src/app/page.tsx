"use client";

import { useState, useCallback, useEffect } from "react";
import dynamic from "next/dynamic";
import type { SentinelEvent } from "@/types/events";
import EventSidebar from "@/components/EventSidebar";
import IncidentTimeline from "@/components/IncidentTimeline";
import BriefingPanel from "@/components/BriefingPanel";

// Dynamically import the map to avoid SSR issues with Mapbox GL
const LiveMap = dynamic(() => import("@/components/LiveMap"), {
  ssr: false,
  loading: () => (
    <div className="flex h-full w-full items-center justify-center bg-[var(--bg-primary)]">
      <div className="flex flex-col items-center gap-3">
        <div className="h-8 w-8 animate-spin rounded-full border-2 border-indigo-400 border-t-transparent" />
        <p className="text-xs text-[var(--text-muted)]">Loading map…</p>
      </div>
    </div>
  ),
});

export default function DashboardPage() {
  const [isMounted, setIsMounted] = useState(false);
  const [selectedEvent, setSelectedEvent] = useState<SentinelEvent | null>(
    null
  );

  useEffect(() => {
    setIsMounted(true);
  }, []);

  const handleSelectEvent = useCallback((event: SentinelEvent) => {
    setSelectedEvent(event);
  }, []);

  const handleCloseSidebar = useCallback(() => {
    setSelectedEvent(null);
  }, []);

  if (!isMounted) return null;

  return (
    <div className="flex h-full flex-col">
      {/* ── Main content area: Map + Timeline ────────────────────────── */}
      <div className="relative flex flex-1 overflow-hidden">
        {/* Map fills remaining space */}
        <div className="relative flex-1">
          <LiveMap onSelectEvent={handleSelectEvent} />
          {/* Event detail sidebar overlays the map from the left */}
          <EventSidebar
            event={selectedEvent}
            onClose={handleCloseSidebar}
          />
        </div>

        {/* Timeline right sidebar */}
        <aside
          className="hidden w-[320px] shrink-0 border-l border-white/5 bg-[var(--bg-secondary)] md:flex md:flex-col"
        >
          <IncidentTimeline onSelectEvent={handleSelectEvent} />
        </aside>
      </div>

      {/* ── Briefing panel at bottom ──────────────────────────────────── */}
      <BriefingPanel />
    </div>
  );
}
