"use client";

import { Menu, X } from "lucide-react";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useRef, useState } from "react";
import { type Action, links, productPages, site } from "@/content/site";
import { cn } from "@/lib/cn";
import { ButtonLink, Icon } from "./controls";
import { FabriqMark, GitHubLogo } from "./logos";
import { SiteLink } from "./site-link";

export function Logo() {
  return (
    <Link className="logo" href={links.home}>
      <span>
        <FabriqMark />
      </span>
      {site.name}
    </Link>
  );
}

/** A link that knows when it points at the page it's on. */
export function PageLink({ label, href }: Action) {
  const here = usePathname() === href;
  return (
    <SiteLink href={href} aria-current={here ? "page" : undefined}>
      {label}
    </SiteLink>
  );
}

export function Nav() {
  const [open, setOpen] = useState(false);
  const bar = useRef<HTMLDivElement>(null);
  const button = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    if (!open) return;
    const onKey = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      setOpen(false);
      button.current?.focus();
    };
    /* a click outside the bar, or on any link in it, closes the menu */
    const onClick = (event: MouseEvent) => {
      const target = event.target as Element;
      if (!bar.current?.contains(target) || target.closest("a")) setOpen(false);
    };
    document.addEventListener("keydown", onKey);
    document.addEventListener("click", onClick);
    return () => {
      document.removeEventListener("keydown", onKey);
      document.removeEventListener("click", onClick);
    };
  }, [open]);

  return (
    <div className="topbar" ref={bar}>
      <nav className="wrap" aria-label="Main">
        <Logo />
        <div className={cn("nav-links", open && "open")} id="site-menu">
          {productPages.map((page) => (
            <PageLink key={page.href} {...page} />
          ))}
        </div>
        <a
          className="github-link"
          href={links.github}
          aria-label="Fabriq on GitHub"
        >
          <GitHubLogo />
          <span className="github-text">{site.github}</span>
        </a>
        <ButtonLink primary href={site.start.href}>
          {site.start.label}
        </ButtonLink>
        <button
          ref={button}
          className="btn menu-button"
          type="button"
          aria-label={site.menu}
          aria-expanded={open}
          aria-controls="site-menu"
          onClick={() => setOpen(!open)}
        >
          <Icon of={open ? X : Menu} />
        </button>
      </nav>
    </div>
  );
}
