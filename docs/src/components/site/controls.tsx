import type { LucideIcon } from "lucide-react";
import type { ButtonHTMLAttributes, ReactNode } from "react";
import { cn } from "@/lib/cn";
import { SiteLink } from "./site-link";

/** An icon from lucide, at the weight and size the site uses. */
export function Icon({ of: Glyph }: { of: LucideIcon }) {
  return <Glyph className="icon" strokeWidth={1.8} aria-hidden="true" />;
}

type ButtonProps = ButtonHTMLAttributes<HTMLButtonElement> & {
  icon?: LucideIcon;
};

export function Button({ icon, className, children, ...props }: ButtonProps) {
  return (
    <button type="button" className={cn("btn", className)} {...props}>
      {icon && <Icon of={icon} />}
      {children}
    </button>
  );
}

export function ButtonLink({
  href,
  primary = false,
  children,
}: {
  href: string;
  primary?: boolean;
  children: ReactNode;
}) {
  return (
    <SiteLink href={href} className={cn("btn", primary && "btn-primary")}>
      {children}
    </SiteLink>
  );
}

type SegmentedProps = {
  options: readonly { id: string; label: ReactNode }[];
  isPressed: (index: number) => boolean;
  onPress: (index: number) => void;
  /** Sits flush against the top of a window, with no border of its own. */
  flush?: boolean;
  columns?: 2 | 3 | 4;
} & ({ label: string } | { labelledBy: string });

/** A row of joined buttons, one or more of them pressed. */
export function Segmented({
  options,
  isPressed,
  onPress,
  flush = false,
  columns = 2,
  ...name
}: SegmentedProps) {
  return (
    <fieldset
      className={cn(
        "segmented",
        flush && "segmented-flush",
        columns > 2 && `cols-${columns}`,
      )}
      aria-label={"label" in name ? name.label : undefined}
      aria-labelledby={"labelledBy" in name ? name.labelledBy : undefined}
    >
      {options.map((option, index) => (
        <button
          key={option.id}
          type="button"
          aria-pressed={isPressed(index)}
          onClick={() => onPress(index)}
        >
          {option.label}
        </button>
      ))}
    </fieldset>
  );
}

/** Options whose label is all there is to them. */
export const named = (labels: readonly string[]) =>
  labels.map((label) => ({ id: label, label }));
