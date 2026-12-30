import Link from "next/link";
import type { ComponentProps } from "react";

type SiteLinkProps = Omit<ComponentProps<"a">, "href"> & { href: string };

/** Client-side navigation inside the site, an ordinary link to anywhere else. */
export function SiteLink({ href, ...props }: SiteLinkProps) {
  if (/^https?:/.test(href)) return <a href={href} {...props} />;
  return <Link href={href} {...props} />;
}
