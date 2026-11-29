const UNITS = ["KB", "MB", "GB", "TB"];

/** A byte count for a line of copy: 0 → "0 B", 1023 → "1023 B", 4_200_000 → "4 MB", 13_010_000 → "12.4 MB". */
export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${Math.round(bytes)} B`;
  let value = bytes / 1024;
  let unit = 0;
  while (value >= 1024 && unit < UNITS.length - 1) {
    value /= 1024;
    unit += 1;
  }
  // A value the one-decimal rounding would print as "1024" reads as the next unit (1024**2 - 1 → "1 MB").
  if (value >= 1023.95 && unit < UNITS.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return `${value.toFixed(1).replace(/\.0$/, "")} ${UNITS[unit]}`;
}
