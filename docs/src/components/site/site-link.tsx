"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import type { ComponentProps, MouseEvent } from "react";
import { holdAtStart } from "./scrolling";

type SiteLinkProps = Omit<ComponentProps<"a">, "href"> & { href: string };
type Router = ReturnType<typeof useRouter>;

/* The last click Next.js was given. It's still loading that page for as long as
   the address is the one the reader clicked from. */
let given = { from: "", to: "" };
let waiting = 0;

/** Goes to a section again, from wherever an earlier glide has got to. */
function glideAgain(section: Element | null) {
  window.scrollTo({ top: window.scrollY, behavior: "instant" });
  cancelAnimationFrame(waiting);
  /* a glide started before the old one has stopped falls short */
  waiting = requestAnimationFrame(() => {
    waiting = requestAnimationFrame(() => section?.scrollIntoView());
  });
}

/* Next.js goes to other addresses. A link to where the reader already is stays
   ours: Next.js ignores one to the #section in the address, and then scrolls
   the next page to it. For one to the whole page it writes to the history each
   time, and Safari limits how often. */
function follow(event: MouseEvent<HTMLAnchorElement>, router: Router) {
  const { hash, href, pathname, target } = event.currentTarget;
  if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
  if (target) return;
  const { location } = window;
  const loading = given.from === location.href;
  /* the site's links have no ?query, but the reader's address can */
  if (pathname !== location.pathname || hash !== location.hash) {
    /* the second half of a double click, and Next.js is on its way there */
    if (hash && event.detail > 1 && loading && given.to === href) {
      event.preventDefault();
    } else {
      given = { from: location.href, to: href };
    }
    return;
  }
  event.preventDefault();
  if (loading) {
    /* the reader has changed their mind about the page they were waiting for */
    given = { from: "", to: "" };
    router.replace(location.href, { scroll: false });
  }
  const section = document.getElementById(hash.slice(1));
  if (!hash) {
    window.scrollTo({ top: 0, behavior: "instant" });
    holdAtStart();
  } else if (event.detail > 1) glideAgain(section);
  else section?.scrollIntoView();
}

/** Client-side navigation inside the site, an ordinary link to anywhere else. */
export function SiteLink({ href, ...props }: SiteLinkProps) {
  const router = useRouter();
  if (/^https?:/.test(href)) return <a href={href} {...props} />;
  return (
    <Link href={href} onClick={(event) => follow(event, router)} {...props} />
  );
}
