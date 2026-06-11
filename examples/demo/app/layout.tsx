import type { ReactNode } from "react";
import "./globals.css";

export const metadata = {
  title: "roomcast demo — multiplayer cursors + shared todo",
  description:
    "A live demo of the roomcast collaboration engine: presence cursors and a CRDT-backed shared todo list.",
};

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
