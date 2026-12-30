"use client";

import { Menu, X } from "lucide-react";
import { usePathname } from "next/navigation";
import { useEffect, useRef, useState } from "react";
import { type Action, links, productPages, site } from "@/content/site";
import { cn } from "@/lib/cn";
import { ButtonLink, Icon } from "./controls";
import { FabriqMark, GitHubLogo } from "./logos";
import { SiteLink } from "./site-link";

export function Logo() {
  return (
    <SiteLink className="logo" href={links.home}>
      <span>
        <FabriqMark />
      </span>
      {site.name}
    </SiteLink>
  );
}

/** Works without a history entry, so Back still leaves the page. */
export function SkipLink() {
  return (
    // biome-ignore lint/a11y/useValidAnchor: it does go to a section, and works as a plain link before the script runs
    <a
      className="btn btn-primary skip-link"
      href="#content"
      onClick={(event) => {
        const content = document.getElementById("content");
        if (!content) return;
        event.preventDefault();
        content.focus({ preventScroll: true });
        content.scrollIntoView();
      }}
    >
      {site.skip}
    </a>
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
  const byKeyboard = useRef(false);

  useEffect(() => {
    if (!open) return;
    /* the links come before the button, so Tab would go past them */
    if (byKeyboard.current) {
      bar.current
        ?.querySelector<HTMLElement>("#site-menu a")
        ?.focus({ preventScroll: true });
    }
    const close = () => setOpen(false);
    const onKey = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      setOpen(false);
      button.current?.focus({ preventScroll: true });
    };
    /* a click outside the bar, or on any link in it, closes the menu */
    const onClick = (event: MouseEvent) => {
      const target = event.target as Element;
      if (!bar.current?.contains(target) || target.closest("a")) setOpen(false);
    };
    /* the open menu would cover whatever has focus next */
    const onFocus = (event: FocusEvent) => {
      if (!bar.current?.contains(event.target as Element)) setOpen(false);
    };
    document.addEventListener("focusin", onFocus);
    document.addEventListener("keydown", onKey);
    document.addEventListener("click", onClick);
    window.addEventListener("popstate", close);
    return () => {
      document.removeEventListener("focusin", onFocus);
      document.removeEventListener("keydown", onKey);
      document.removeEventListener("click", onClick);
      window.removeEventListener("popstate", close);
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
          onClick={(event) => {
            /* Enter and Space count no clicks */
            byKeyboard.current = event.detail === 0;
            setOpen(!open);
          }}
        >
          <Icon of={open ? X : Menu} />
        </button>
      </nav>
    </div>
  );
}
