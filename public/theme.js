/**
 * theme.js - Shared Museum Limestone & Iron-Gall Ink design tokens for JS/D3 modules.
 */

export const THEME = {
  limestone: "#f6f1e7",
  surface: "#fbf8f2",
  surfaceRaised: "#ece4d5",
  seafoam: "#9e3b24",
  terracotta: "#9e3b24",
  nebula: "#234066",
  lapis: "#234066",
  ember: "#7d5628",
  sepia: "#7d5628",
  ice: "#1a1612",
  ink: "#1a1612",
  mist: "#544a3f",
  frost: "#665b4e",
  slate: "#4a4238",
  coral: "#8c2f1a",
  gold: "#946b2d",
  mutedBar: "#b8b0a2",
  era: {
    pre_2018: "#9e3b24",
    "2018_2022": "#7d5628",
    "2023_2026": "#234066",
  },
};

export const SERIES_PALETTE = [
  THEME.seafoam,
  THEME.ember,
  THEME.nebula,
  THEME.gold,
  THEME.coral,
  THEME.slate,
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
