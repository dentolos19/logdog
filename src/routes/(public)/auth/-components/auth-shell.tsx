import { Link } from "@tanstack/react-router";
import type { ReactNode } from "react";

import { Card, CardContent, CardDescription, CardFooter, CardHeader, CardTitle } from "#/components/ui/card";

type AuthShellProps = {
  title: string;
  description: string;
  footer: ReactNode;
  children: ReactNode;
};

/** The frame both auth pages share. The logo leads back to the landing page. */
export function AuthShell({ title, description, footer, children }: AuthShellProps) {
  return (
    <main
      className={
        "flex min-h-[calc(100dvh-var(--concept-notice-height))] flex-col items-center justify-center gap-6 px-4 py-8 [view-transition-name:content]"
      }
    >
      <Link className={"rounded-md outline-none focus-visible:ring-3 focus-visible:ring-ring/50"} to={"/"}>
        <img alt={"Logdog Home"} className={"h-11 w-auto"} src={"/logo-dark.png"} />
      </Link>
      <Card className={"w-full max-w-sm"}>
        <CardHeader>
          <CardTitle className={"text-xl"}>
            <h1>{title}</h1>
          </CardTitle>
          <CardDescription>{description}</CardDescription>
        </CardHeader>
        <CardContent>{children}</CardContent>
        <CardFooter className={"justify-center gap-1 text-sm text-muted-foreground"}>{footer}</CardFooter>
      </Card>
    </main>
  );
}
