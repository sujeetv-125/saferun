import type { ReactNode } from "react";
import type { BadgeTone } from "../labels";

const TONE_CLASS: Readonly<Record<BadgeTone, string>> = {
  neutral: "bg-neutral-bg text-neutral-ink border-neutral-border",
  ok: "bg-ok-soft text-ok border-ok-border",
  warn: "bg-warn-soft text-warn border-warn-border",
  err: "bg-err-soft text-err border-err-border",
};

export function StatusBadge({
  tone = "neutral",
  children,
}: {
  tone?: BadgeTone;
  children: ReactNode;
}) {
  return (
    <span
      className={`inline-flex shrink-0 items-center whitespace-nowrap rounded border px-1.5 py-0.5 text-xs font-medium leading-tight ${TONE_CLASS[tone]}`}
    >
      {children}
    </span>
  );
}
