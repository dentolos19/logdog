/** Returns what is wrong with an email address, or `null` when it can be sent. The server checks it again. */
export function getEmailError(email: string) {
  if (!email.trim()) return "Email is required.";
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email.trim())) return "Please enter a valid email address.";
  return null;
}
