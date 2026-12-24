import { createFileRoute, Link, useRouter } from "@tanstack/react-router";
import { type FormEvent, useEffect, useMemo, useState } from "react";

import { useAuth } from "#/components/auth-provider";
import { Button } from "#/components/ui/button";
import { Field, FieldContent, FieldError, FieldGroup, FieldLabel } from "#/components/ui/field";
import { Input } from "#/components/ui/input";
import { Spinner } from "#/components/ui/spinner";
import { AuthShell } from "#/routes/(public)/auth/-components/auth-shell";
import { authSearchSchema } from "#/routes/(public)/auth/-components/return-path";

type FormError = { field?: "email" | "password"; message: string };

export const Route = createFileRoute("/(public)/auth/")({
  validateSearch: authSearchSchema,
  head: () => ({ meta: [{ title: "Sign In - Logdog" }] }),
  component: LoginPage,
});

function LoginPage() {
  const { history } = useRouter();
  const { ended, from } = Route.useSearch();
  const { signIn, isAuthenticated, isLoading } = useAuth();

  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<FormError | null>(null);
  const [isSubmitting, setIsSubmitting] = useState(false);

  const validationError = useMemo((): FormError | null => {
    if (!email.trim()) {
      return { field: "email", message: "Email is required." };
    }
    const normalizedEmail = email.trim();
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(normalizedEmail)) {
      return { field: "email", message: "Please enter a valid email address." };
    }
    if (!password) {
      return { field: "password", message: "Password is required." };
    }
    return null;
  }, [email, password]);

  useEffect(() => {
    if (!isLoading && isAuthenticated) {
      history.replace(from ?? "/dashboard");
    }
  }, [from, history, isAuthenticated, isLoading]);

  if (isLoading || isAuthenticated) {
    return (
      <main className={"flex min-h-dvh items-center justify-center"}>
        <Spinner className={"size-8"} />
      </main>
    );
  }

  const onSubmit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setError(null);

    if (validationError !== null) {
      setError(validationError);
      if (validationError?.field !== undefined) {
        document.getElementById(validationError.field)?.focus();
      }
      return;
    }

    setIsSubmitting(true);
    try {
      await signIn(email.trim(), password);
    } catch (error) {
      setError({ message: error instanceof Error ? error.message : "Something went wrong. Please try again." });
    } finally {
      setIsSubmitting(false);
    }
  };

  return (
    <AuthShell
      description={
        ended
          ? "Your session ended. Sign in to pick up where you left off."
          : "Enter your credentials to access your account."
      }
      footer={
        <>
          Don't have an account?
          <Link
            className={
              "rounded-sm text-foreground underline underline-offset-4 outline-none hover:text-primary focus-visible:ring-3 focus-visible:ring-ring/50"
            }
            search={{ from }}
            to={"/auth/new"}
          >
            Sign Up
          </Link>
        </>
      }
      title={"Sign In"}
    >
      <form className={"flex flex-col gap-4"} noValidate onSubmit={onSubmit}>
        <FieldGroup>
          <Field>
            <FieldLabel htmlFor={"email"}>Email</FieldLabel>
            <FieldContent>
              <Input
                autoComplete={"email"}
                aria-describedby={error?.field === "email" ? "email-error" : undefined}
                aria-invalid={error?.field === "email"}
                id={"email"}
                onChange={(event) => setEmail(event.target.value)}
                placeholder={"you@example.com"}
                type={"email"}
                value={email}
              />
              {error?.field === "email" && <FieldError id={"email-error"}>{error.message}</FieldError>}
            </FieldContent>
          </Field>

          <Field>
            <FieldLabel htmlFor={"password"}>Password</FieldLabel>
            <FieldContent>
              <Input
                autoComplete={"current-password"}
                aria-describedby={error?.field === "password" ? "password-error" : undefined}
                aria-invalid={error?.field === "password"}
                id={"password"}
                onChange={(event) => setPassword(event.target.value)}
                type={"password"}
                value={password}
              />
              {error?.field === "password" && <FieldError id={"password-error"}>{error.message}</FieldError>}
            </FieldContent>
          </Field>

          {error !== null && error.field === undefined && <FieldError>{error.message}</FieldError>}

          <Button className={"w-full"} disabled={isSubmitting} type={"submit"}>
            {isSubmitting && <Spinner data-icon={"inline-start"} />}
            Sign In
          </Button>
        </FieldGroup>
      </form>
    </AuthShell>
  );
}
