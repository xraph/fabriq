"use client";

import { useState } from "react";
import type { recall } from "@/content/home";
import { cn } from "@/lib/cn";
import { named, Segmented } from "../controls";

/** The same question asked by two signed-in customers. */
export function RecallDemo({ copy }: { copy: typeof recall }) {
  const [customer, setCustomer] = useState(0);
  const { name, rows } = copy.customers[customer];
  return (
    <div className="demo-stack recall">
      <Segmented
        label={copy.label}
        options={named(copy.customers.map((c) => c.name))}
        isPressed={(index) => index === customer}
        onPress={setCustomer}
      />
      <p className="question">{copy.question}</p>
      <table>
        <thead>
          <tr>
            {copy.heads.map((head) => (
              <th scope="col" key={head}>
                {head}
              </th>
            ))}
          </tr>
        </thead>
        <tbody key={name}>
          {rows.map((row, index) => (
            <tr key={row.title} style={{ animationDelay: `${index * 70}ms` }}>
              <td>
                {row.title}
                <small>{row.text}</small>
              </td>
              {row.ranks.map((rank, source) => (
                <td
                  key={copy.heads[source + 1]}
                  className={cn(rank === 1 && "winner")}
                >
                  {rank ? (
                    `#${rank}`
                  ) : (
                    <span className="visually-hidden">{copy.missing}</span>
                  )}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
