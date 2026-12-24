import { Badge } from "#/components/ui/badge";

const SEVERITY_CLASS_NAMES: Record<string, string> = {
  critical: "bg-destructive text-background",
  high: "bg-destructive/15 text-destructive",
  medium: "bg-warning/15 text-warning",
};

export function severityLabel(severity: string) {
  const normalized = severity.trim().toLowerCase();
  return normalized === "" ? "" : `${normalized[0].toUpperCase()}${normalized.slice(1)} Severity`;
}

export function SeverityBadge({ severity }: { severity: string }) {
  const label = severityLabel(severity);
  if (label === "") {
    return null;
  }

  return (
    <Badge className={SEVERITY_CLASS_NAMES[severity.trim().toLowerCase()]} variant={"secondary"}>
      {label}
    </Badge>
  );
}
