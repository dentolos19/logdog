/** Returns what is wrong with a log group's name, or `null` when it can be saved. */
export function getGroupNameError(name: string) {
  if (!name.trim()) return "Name is required.";
  if (name.trim().length > 200) return "Name must be 200 characters or less.";
  return null;
}
