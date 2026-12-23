import { Link } from "@tanstack/react-router";

import { Button } from "#/components/ui/button";
import { Empty, EmptyContent, EmptyDescription, EmptyHeader, EmptyTitle } from "#/components/ui/empty";

export default function NotFound() {
  return (
    <main className={"flex min-h-dvh items-center justify-center"}>
      <meta content={"noindex"} name={"robots"} />
      <Empty>
        <EmptyHeader>
          <EmptyTitle asChild>
            <h1>Page Not Found</h1>
          </EmptyTitle>
          <EmptyDescription>The page that you are looking for does not exist.</EmptyDescription>
        </EmptyHeader>
        <EmptyContent>
          <Button asChild>
            <Link to={"/"}>Home</Link>
          </Button>
        </EmptyContent>
      </Empty>
    </main>
  );
}
