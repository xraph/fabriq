import { Check, type LucideIcon, Minus, X } from "lucide-react";
import { cn } from "@/lib/cn";
import { Icon } from "./controls";
import { Rich } from "./rich";

export type Cell = { mark?: "yes" | "no" | "partial"; text: string };
export const yes = (text: string): Cell => ({ mark: "yes", text });
export const no = (text: string): Cell => ({ mark: "no", text });
export const partly = (text: string): Cell => ({ mark: "partial", text });

export type Comparison = {
  corner: string;
  heads: readonly string[];
  rows: readonly { question: string; cells: readonly Cell[] }[];
};

const MARKS: Record<NonNullable<Cell["mark"]>, LucideIcon> = {
  yes: Check,
  no: X,
  partial: Minus,
};

export function ComparisonTable({
  table: { corner, heads, rows },
  wide = false,
}: {
  table: Comparison;
  wide?: boolean;
}) {
  return (
    <table className={cn("comparison", wide && "comparison-wide")}>
      <thead>
        <tr>
          <th scope="col">
            <span className="visually-hidden">{corner}</span>
          </th>
          {heads.map((head) => (
            <th scope="col" key={head}>
              {head}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {rows.map((row) => (
          <tr key={row.question}>
            <th scope="row">{row.question}</th>
            {row.cells.map(({ mark, text }, index) => (
              <td data-l={heads[index]} key={heads[index]}>
                {mark ? (
                  <div className={`mark-${mark}`}>
                    <Icon of={MARKS[mark]} />
                    <span>{text}</span>
                  </div>
                ) : (
                  <Rich>{text}</Rich>
                )}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}
