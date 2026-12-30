import { footer } from "@/content/site";
import { Logo, PageLink } from "./nav";

export function Footer() {
  return (
    <footer>
      <div className="wrap">
        <div>
          <Logo />
          <p className="muted">{footer.license}</p>
        </div>
        {footer.columns.map((column) => (
          <div key={column.title}>
            <h3>{column.title}</h3>
            <ul>
              {column.links.map((link) => (
                <li key={link.href}>
                  <PageLink {...link} />
                </li>
              ))}
            </ul>
          </div>
        ))}
      </div>
    </footer>
  );
}
