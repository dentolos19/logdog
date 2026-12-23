import { createFileRoute, Link, useNavigate } from "@tanstack/react-router";
import { type FormEvent, useEffect, useMemo, useState } from "react";

import { useAuth } from "#/components/auth-provider";
import { Turnstile } from "#/components/turnstile";
import { Button } from "#/components/ui/button";
import { Card, CardContent, CardDescription, CardFooter, CardHeader, CardTitle } from "#/components/ui/card";
import { Field, FieldContent, FieldError, FieldGroup, FieldLabel } from "#/components/ui/field";
import { Input } from "#/components/ui/input";
import { Spinner } from "#/components/ui/spinner";

type FormError = { field?: "email" | "password" | "confirm-password"; message: string };

export const Route = createFileRoute("/(public)/auth/new")({
  head: () => ({ meta: [{ title: "Sign Up - Logdog" }] }),
  component: RegisterPage,
});

function RegisterPage() {
  const navigate = useNavigate();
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
    if (!email.trim()) {
      return { field: "email", message: "Email is required." };
    }
    const normalizedEmail = email.trim();
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(normalizedEmail)) {
      return { field: "email", message: "Please enter a valid email address." };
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
      void navigate({ to: "/dashboard" });
    }
  }, [isAuthenticated, isLoading, navigate]);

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
      return;
    }

    setIsSubmitting(true);
    try {
      await signUp(email.trim(), password, turnstileToken);
      await navigate({ to: "/dashboard" });
    } catch (error) {
      setError({ message: error instanceof Error ? error.message : "Something went wrong. Please try again." });
      setTurnstileToken(null);
      setChallenge((value) => value + 1);
    } finally {
      setIsSubmitting(false);
    }
  };

  return (
    <main className={"flex min-h-dvh items-center justify-center p-4"}>
      <Card className={"w-full max-w-sm"}>
        <CardHeader>
          <CardTitle className={"text-xl"}>
            <h1>Sign Up</h1>
          </CardTitle>
          <CardDescription>Enter your details below to get started.</CardDescription>
        </CardHeader>

        <CardContent>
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
                {isSubmitting && <Spinner />}
                Sign Up
              </Button>
            </FieldGroup>
          </form>
        </CardContent>

        <CardFooter className={"justify-center text-sm text-muted-foreground"}>
          Already have an account?&nbsp;
          <Link className={"text-foreground underline-offset-4 hover:underline"} to={"/auth"}>
            Sign In
          </Link>
        </CardFooter>
      </Card>
    </main>
  );
}
