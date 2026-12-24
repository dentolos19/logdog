import type { ComponentProps } from "react";

import { Field, FieldContent, FieldError, FieldLabel } from "#/components/ui/field";
import { Input } from "#/components/ui/input";

type AuthFieldProps = Omit<ComponentProps<typeof Input>, "id"> & { error?: string; id: string; label: string };

/** A labelled input with its error below it. */
export function AuthField({ error, id, label, ...props }: AuthFieldProps) {
  const errorId = `${id}-error`;
  return (
    <Field>
      <FieldLabel htmlFor={id}>{label}</FieldLabel>
      <FieldContent>
        <Input aria-describedby={error && errorId} aria-invalid={error !== undefined} id={id} {...props} />
        {error && <FieldError id={errorId}>{error}</FieldError>}
      </FieldContent>
    </Field>
  );
}
