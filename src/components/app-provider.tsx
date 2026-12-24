import type { ReactNode } from "react";

import { AuthProvider } from "#/components/auth-provider";
import { Toaster } from "#/components/ui/sonner";
import { TooltipProvider } from "#/components/ui/tooltip";

export default function AppProvider({ children }: { children: ReactNode }) {
  return (
    <AuthProvider>
      <TooltipProvider>
        {children}
        <Toaster
          // Below the page header and tabs, and clear of the chat input at the bottom.
          mobileOffset={{ top: 104 }}
          offset={{ top: 104 }}
          position={"top-center"}
        />
      </TooltipProvider>
    </AuthProvider>
  );
}
