import type { Metadata } from "next";
import { Inter } from "next/font/google";
import "./globals.css";
import { WebSocketProvider } from "@/contexts/WebSocketContext";
import Navbar from "@/components/Navbar";

const inter = Inter({
  variable: "--font-inter",
  subsets: ["latin"],
  display: "swap",
});

export const metadata: Metadata = {
  title: "SentinelX — Real-Time Crisis Monitor",
  description:
    "Live global crisis monitoring dashboard powered by AI. Track events, view heatmaps, and receive AI-generated intelligence briefings.",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en" className="dark" suppressHydrationWarning>
      <body className={`${inter.variable} antialiased`} suppressHydrationWarning>
        <WebSocketProvider>
          <div className="flex h-screen flex-col">
            <Navbar />
            <main className="relative flex-1 overflow-hidden">
              {children}
            </main>
          </div>
        </WebSocketProvider>
      </body>
    </html>
  );
}
