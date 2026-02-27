"use client";

import { useEffect, useRef, useCallback, useState } from "react";
import mapboxgl from "mapbox-gl";
import "mapbox-gl/dist/mapbox-gl.css";
import { useWebSocket } from "@/contexts/WebSocketContext";
import { SEVERITY_COLORS, type SentinelEvent, type Severity } from "@/types/events";

const MAPBOX_TOKEN = process.env.NEXT_PUBLIC_MAPBOX_TOKEN ?? "";

interface LiveMapProps {
    onSelectEvent: (event: SentinelEvent) => void;
}

export default function LiveMap({ onSelectEvent }: LiveMapProps) {
    const mapContainer = useRef<HTMLDivElement>(null);
    const map = useRef<mapboxgl.Map | null>(null);
    const markersRef = useRef<Map<string, mapboxgl.Marker>>(new Map());
    const { events } = useWebSocket();
    const [mapReady, setMapReady] = useState(false);

    // Initialize map
    useEffect(() => {
        if (!mapContainer.current || map.current) return;

        mapboxgl.accessToken = MAPBOX_TOKEN;

        if (!MAPBOX_TOKEN) return;

        const m = new mapboxgl.Map({
            container: mapContainer.current,
            style: "mapbox://styles/mapbox/dark-v11",
            center: [30, 20],
            zoom: 2.2,
            pitch: 0,
            antialias: true,
            attributionControl: false,
        });

        m.addControl(new mapboxgl.NavigationControl({ showCompass: false }), "bottom-right");

        m.on("load", () => {
            setMapReady(true);
        });

        map.current = m;

        return () => {
            m.remove();
            map.current = null;
        };
    }, []);

    // Create marker element
    const createMarkerEl = useCallback(
        (event: SentinelEvent) => {
            const severity = (event.severity ?? "LOW") as Severity;
            const color = SEVERITY_COLORS[severity] || SEVERITY_COLORS.LOW;
            const size = Math.max(12, Math.min(28, 8 + event.risk_score * 20));

            const el = document.createElement("div");
            el.className = "sentinel-marker";
            el.style.cssText = `
        width: ${size}px;
        height: ${size}px;
        border-radius: 50%;
        background: ${color};
        border: 2px solid rgba(255,255,255,0.25);
        box-shadow: 0 0 ${size}px ${color}80, 0 0 ${size * 2}px ${color}30;
        cursor: pointer;
        transition: transform 0.2s, box-shadow 0.2s;
        animation: marker-appear 0.5s cubic-bezier(0.34, 1.56, 0.64, 1) forwards;
        transform: scale(0);
      `;

            el.addEventListener("mouseenter", () => {
                el.style.transform = "scale(1.4)";
                el.style.boxShadow = `0 0 ${size * 1.5}px ${color}, 0 0 ${size * 3}px ${color}50`;
            });
            el.addEventListener("mouseleave", () => {
                el.style.transform = "scale(1)";
                el.style.boxShadow = `0 0 ${size}px ${color}80, 0 0 ${size * 2}px ${color}30`;
            });

            el.addEventListener("click", () => onSelectEvent(event));

            return el;
        },
        [onSelectEvent]
    );

    // Sync markers with events
    useEffect(() => {
        if (!mapReady || !map.current) return;

        const currentIds = new Set(events.map((e) => e.event_id));
        const existing = markersRef.current;

        // Remove old markers
        for (const [id, marker] of existing) {
            if (!currentIds.has(id)) {
                marker.remove();
                existing.delete(id);
            }
        }

        // Add new markers
        for (const event of events) {
            if (
                !event.lat ||
                !event.lng ||
                existing.has(event.event_id)
            )
                continue;

            const el = createMarkerEl(event);
            const marker = new mapboxgl.Marker({ element: el })
                .setLngLat([event.lng, event.lat])
                .addTo(map.current!);

            existing.set(event.event_id, marker);
        }
    }, [events, mapReady, createMarkerEl]);

    return (
        <div className="relative h-full w-full">
            <div ref={mapContainer} className="absolute inset-0" />

            {/* No token warning overlay */}
            {!MAPBOX_TOKEN && (
                <div className="absolute inset-0 z-10 flex items-center justify-center bg-[var(--bg-primary)]/90">
                    <div className="glass-card max-w-md p-8 text-center">
                        <p className="text-lg font-semibold text-indigo-300">
                            Mapbox Token Required
                        </p>
                        <p className="mt-2 text-sm text-[var(--text-secondary)]">
                            Set <code className="text-cyan-300">NEXT_PUBLIC_MAPBOX_TOKEN</code> in your{" "}
                            <code className="text-cyan-300">.env.local</code> file.
                        </p>
                    </div>
                </div>
            )}
        </div>
    );
}
