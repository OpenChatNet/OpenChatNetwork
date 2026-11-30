import { t } from "./i18n";

/** Messages closer together than this share one time divider (WeChat's rule). */
export const TIME_DIVIDER_GAP_MS = 5 * 60 * 1000;

const MONTHS_EN = [
  "Jan",
  "Feb",
  "Mar",
  "Apr",
  "May",
  "Jun",
  "Jul",
  "Aug",
  "Sep",
  "Oct",
  "Nov",
  "Dec",
];

// Presentation-only time format: "14:22" from epoch milliseconds.
function clockText(ms: number): string {
  const d = new Date(ms);
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  return `${hh}:${mm}`;
}

function calendarDay(d: Date): string {
  return `${d.getFullYear()}-${d.getMonth()}-${d.getDate()}`;
}

/**
 * Whether a divider opens the group `ms` belongs to: before the first
 * timed message, and whenever the gap to the previous message is at
 * least `TIME_DIVIDER_GAP_MS`. A message without a timestamp never does.
 */
export function startsTimeGroup(ms: number, prevMs: number | null): boolean {
  if (!(ms > 0)) return false;
  return prevMs === null || ms - prevMs >= TIME_DIVIDER_GAP_MS;
}

/**
 * Divider text in the interface language: the clock ("14:22") today, a
 * localized "yesterday" label before the clock yesterday, a localized date
 * before that.
 */
export function dividerLabel(ms: number, now = Date.now()): string {
  const d = new Date(ms);
  const time = clockText(ms);
  const today = new Date(now);
  const yesterday = new Date(now);
  yesterday.setDate(today.getDate() - 1);
  if (calendarDay(d) === calendarDay(today)) return t("chats.timeToday", { time });
  if (calendarDay(d) === calendarDay(yesterday)) return t("chats.timeYesterday", { time });
  return t("chats.timeEarlier", {
    month: d.getMonth() + 1,
    monthEn: MONTHS_EN[d.getMonth()],
    day: d.getDate(),
    time,
  });
}
