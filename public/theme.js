/**
 * theme.js - Shared Observatory Ephemeris design tokens for JS/D3 modules.
 */

export const THEME = {
  limestone: "#e7edf1",
  surface: "#f8fafb",
  surfaceRaised: "#d3dde4",
  seafoam: "#a83224",
  terracotta: "#a83224",
  nebula: "#1f4a78",
  lapis: "#1f4a78",
  ember: "#7a4d16",
  sepia: "#7a4d16",
  ice: "#101b26",
  ink: "#101b26",
  mist: "#344653",
  frost: "#4f6270",
  slate: "#3d5266",
  coral: "#b84630",
  gold: "#825e15",
  mutedBar: "#aab7c1",
  era: {
    pre_2018: "#a83224",
    "2018_2022": "#7a4d16",
    "2023_2026": "#1f4a78",
  },
};

// Alternating luminance: adjacent series differ >= 1.36:1 (end labels use series color as text, so all stay <= L 0.176 / >= 4.5:1 on surface).
export const SERIES_PALETTE = [
  THEME.seafoam,
  THEME.nebula,
  THEME.gold,
  THEME.slate,
  THEME.coral,
  THEME.ember,
];

export function formatEraLabel(era) {
  if (!era) return "";
  if (era === "pre_2018") return "Pre-2018";
  if (era === "2018_2022") return "2018–2022";
  if (era === "2023_2026") return "2023–2026";
  return String(era).replace(/_/g, " ");
}

export function formatQuarter(q) {
  if (!q) return "";
  const m = /^(\d{4})_Q([1-4])$/i.exec(String(q).trim());
  return m ? `Q${m[2]} ${m[1]}` : String(q);
}
