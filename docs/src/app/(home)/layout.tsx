import { Instrument_Sans, JetBrains_Mono } from "next/font/google";
import { Footer } from "@/components/site/footer";
import { Nav, SkipLink } from "@/components/site/nav";
import { SiteRoot } from "@/components/site/site-root";
import { cn } from "@/lib/cn";
import "@/components/site/site.css";

const instrument = Instrument_Sans({
  subsets: ["latin"],
  variable: "--font-instrument",
});

const jetbrains = JetBrains_Mono({
  subsets: ["latin"],
  variable: "--font-jetbrains",
});

export default function Layout({ children }: LayoutProps<"/">) {
  return (
    <SiteRoot className={cn(instrument.variable, jetbrains.variable)}>
      <SkipLink />
      <Nav />
      {children}
      <Footer />
    </SiteRoot>
  );
}
