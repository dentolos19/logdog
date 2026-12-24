import { createFileRoute, Link, useRouter } from "@tanstack/react-router";
import { type FormEvent, useEffect, useMemo, useState } from "react";

import { useAuth } from "#/components/auth-provider";
import { Turnstile } from "#/components/turnstile";
import { Button } from "#/components/ui/button";
import { Field, FieldContent, FieldError, FieldGroup, FieldLabel } from "#/components/ui/field";
import { Input } from "#/components/ui/input";
import { Spinner } from "#/components/ui/spinner";
import { pageHead } from "#/lib/seo";
import { AuthShell } from "#/routes/(public)/auth/-components/auth-shell";
import { getEmailError } from "#/routes/(public)/auth/-components/email";
import { authSearchSchema } from "#/routes/(public)/auth/-components/return-path";

type FormError = { field?: "email" | "password" | "confirm-password"; message: string };

export const Route = createFileRoute("/(public)/auth/new")({
  validateSearch: authSearchSchema,
  component: RegisterPage,
  head: () => pageHead("Sign Up"),
});

function RegisterPage() {
  const { history } = useRouter();
  const { from } = Route.useSearch();
  const { signUp, isAuthenticated, isLoading } = useAuth();

  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [confirmPassword, setConfirmPassword] = useState("");
  const [turnstileToken, setTurnstileToken] = useState<string | null>(null);
  // A token works once, so a failed attempt renders a fresh challenge.
  const [challenge, setChallenge] = useState(0);
  const [error, setError] = useState<FormError | null>(null);
  const [isSubmitting, setIsSubmitting] = useState(false);

  const validationError = useMemo((): FormError | null => {
    const emailError = getEmailError(email);
    if (emailError !== null) {
      return { field: "email", message: emailError };
    }
    if (password.length < 8) {
      return { field: "password", message: "Password must be at least 8 characters." };
    }
    if (password !== confirmPassword) {
      return { field: "confirm-password", message: "Passwords do not match." };
    }
    if (turnstileToken === null) {
      return { message: "Complete the verification challenge." };
    }
    return null;
  }, [confirmPassword, email, password, turnstileToken]);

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

    if (validationError !== null || turnstileToken === null) {
      setError(validationError);
      if (validationError?.field !== undefined) {
        document.getElementById(validationError.field)?.focus();
      }
      return;
    }

    setIsSubmitting(true);
    try {
      await signUp(email.trim(), password, turnstileToken);
    } catch (error) {
      setError({ message: error instanceof Error ? error.message : "Something went wrong. Please try again." });
      setTurnstileToken(null);
      setChallenge((value) => value + 1);
    } finally {
      setIsSubmitting(false);
    }
  };

  return (
    <AuthShell
      description={"Enter your details below to get started."}
      footer={
        <>
          Already have an account?
          <Link
            className={
              "rounded-sm text-foreground underline underline-offset-4 outline-none hover:text-primary focus-visible:ring-3 focus-visible:ring-ring/50"
            }
            search={{ from }}
            to={"/auth"}
          >
            Sign In
          </Link>
        </>
      }
      title={"Sign Up"}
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
                autoComplete={"new-password"}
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

          <Field>
            <FieldLabel htmlFor={"confirm-password"}>Confirm Password</FieldLabel>
            <FieldContent>
              <Input
                autoComplete={"new-password"}
                aria-describedby={error?.field === "confirm-password" ? "confirm-password-error" : undefined}
                aria-invalid={error?.field === "confirm-password"}
                id={"confirm-password"}
                onChange={(event) => setConfirmPassword(event.target.value)}
                type={"password"}
                value={confirmPassword}
              />
              {error?.field === "confirm-password" && (
                <FieldError id={"confirm-password-error"}>{error.message}</FieldError>
              )}
            </FieldContent>
          </Field>

          <Turnstile key={challenge} onToken={setTurnstileToken} />

          {error !== null && error.field === undefined && <FieldError>{error.message}</FieldError>}

          <Button className={"w-full"} disabled={isSubmitting} type={"submit"}>
            {isSubmitting && <Spinner data-icon={"inline-start"} />}
            Sign Up
          </Button>
          <p className={"text-center text-xs text-muted-foreground"}>
            By signing up, you agree to the{" "}
            <a
              className="rounded-sm text-foreground underline underline-offset-4 outline-none hover:text-primary focus-visible:ring-3 focus-visible:ring-ring/50"
              href="https://dennise.me/terms"
              rel="noopener"
              target="_blank"
            >
              Terms of Service
            </a>{" "}
            and{" "}
            <a
              className="rounded-sm text-foreground underline underline-offset-4 outline-none hover:text-primary focus-visible:ring-3 focus-visible:ring-ring/50"
              href="https://dennise.me/privacy"
              rel="noopener"
              target="_blank"
            >
              Privacy Policy
            </a>
            .
          </p>
        </FieldGroup>
      </form>
    </AuthShell>
  );
}
