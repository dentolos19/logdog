import { type ErrorComponentProps, Link, useRouter } from "@tanstack/react-router";

import { Button } from "#/components/ui/button";
import { Empty, EmptyContent, EmptyDescription, EmptyHeader, EmptyTitle } from "#/components/ui/empty";

export default function ErrorOccurred({ error, reset }: ErrorComponentProps) {
  const router = useRouter();

  const handleRetry = () => {
    void router.invalidate();
    reset();
  };

  return (
    <main className={"flex min-h-dvh items-center justify-center"}>
      <Empty>
        <EmptyHeader>
          <EmptyTitle asChild>
            <h1>Something Went Wrong</h1>
          </EmptyTitle>
          <EmptyDescription>
            {import.meta.env.DEV && error instanceof Error
              ? error.message
              : "An unexpected error occurred. Please try again."}
          </EmptyDescription>
        </EmptyHeader>
        <EmptyContent className={"flex-row justify-center"}>
          <Button onClick={handleRetry}>Try Again</Button>
          <Button asChild variant={"outline"}>
            <Link to={"/"}>Home</Link>
          </Button>
        </EmptyContent>
      </Empty>
    </main>
  );
}
