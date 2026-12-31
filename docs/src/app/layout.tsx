import { RootProvider } from "fumadocs-ui/provider/next";
import "./global.css";
import type { Metadata } from "next";
import { Geist, IBM_Plex_Mono } from "next/font/google";
import { KeepPlace } from "@/components/site/keep-place";
import { NOTE_EARLY_INPUT } from "@/components/site/scrolling";
import { siteUrl } from "@/lib/shared";

const geist = Geist({
  subsets: ["latin"],
  variable: "--font-geist",
});

const plexMono = IBM_Plex_Mono({
  weight: ["400", "500", "600"],
  subsets: ["latin"],
  variable: "--font-plex-mono",
});

export const metadata: Metadata = { metadataBase: new URL(siteUrl) };

export default function Layout({ children }: LayoutProps<"/">) {
  return (
    <html
      lang="en"
      className={`${geist.variable} ${plexMono.variable} font-sans`}
      suppressHydrationWarning
    >
      <body className="flex flex-col min-h-screen">
        {/* biome-ignore lint/security/noDangerouslySetInnerHtml: it's our own */}
        <script dangerouslySetInnerHTML={{ __html: NOTE_EARLY_INPUT }} />
        <RootProvider>{children}</RootProvider>
        <KeepPlace />
      </body>
    </html>
  );
}
