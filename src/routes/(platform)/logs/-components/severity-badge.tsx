import { Badge } from "#/components/ui/badge";
import { cn } from "#/lib/utils";

const SEVERITY_CLASS_NAMES: Record<string, string> = {
  critical: "bg-destructive text-background",
  high: "bg-destructive/15 text-destructive",
  medium: "bg-warning/15 text-warning",
};

export function SeverityBadge({ severity, className }: { severity: string; className?: string }) {
  const normalized = severity.trim().toLowerCase();
  if (normalized === "") {
    return null;
  }

  return (
    <Badge className={cn(SEVERITY_CLASS_NAMES[normalized], className)} variant={"secondary"}>
      {normalized[0].toUpperCase() + normalized.slice(1)} Severity
    </Badge>
  );
}
