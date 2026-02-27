// ── SentinelX Event Types ────────────────────────────────────────────────────

export type Severity = "LOW" | "MEDIUM" | "HIGH" | "CRITICAL";

export interface SentinelEvent {
  event_id: string;
  crisis_type: string;
  severity: Severity;
  risk_score: number;
  locations: string[];
  summary: string;
  source_count: number;
  misinfo_flagged: boolean;
  lat: number | null;
  lng: number | null;
  timestamp: string;
}

export interface Briefing {
  briefing_at: string | null;
  summary: string;
  event_count: number;
  top_crisis_types: Record<string, number>;
  top_regions: Record<string, number>;
}

// ── Severity helpers ─────────────────────────────────────────────────────────

export const SEVERITY_COLORS: Record<Severity, string> = {
  LOW: "#22c55e",      // green
  MEDIUM: "#eab308",   // yellow
  HIGH: "#f97316",     // orange
  CRITICAL: "#ef4444", // red
};

export const SEVERITY_ORDER: Record<Severity, number> = {
  LOW: 0,
  MEDIUM: 1,
  HIGH: 2,
  CRITICAL: 3,
};

export const CRISIS_ICONS: Record<string, string> = {
  earthquake: "🌍",
  flood: "🌊",
  wildfire: "🔥",
  hurricane: "🌀",
  tornado: "🌪️",
  tsunami: "🌊",
  conflict: "⚔️",
  terrorism: "💣",
  pandemic: "🦠",
  famine: "🍽️",
  drought: "☀️",
  volcano: "🌋",
  unknown: "⚠️",
};

export function getCrisisIcon(type: string): string {
  return CRISIS_ICONS[type.toLowerCase()] || CRISIS_ICONS.unknown;
}

export function formatRelativeTime(timestamp: string): string {
  const now = Date.now();
  const then = new Date(timestamp).getTime();
  const diff = Math.max(0, now - then);

  if (diff < 60_000) return "just now";
  if (diff < 3_600_000) return `${Math.floor(diff / 60_000)}m ago`;
  if (diff < 86_400_000) return `${Math.floor(diff / 3_600_000)}h ago`;
  return `${Math.floor(diff / 86_400_000)}d ago`;
}
