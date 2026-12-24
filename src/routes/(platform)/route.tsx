import { createFileRoute, Link, Outlet, useNavigate, useRouter } from "@tanstack/react-router";
import { Fragment, useEffect, useMemo } from "react";

import { useAuth } from "#/components/auth-provider";
import Loading from "#/components/loading";
import {
  Breadcrumb,
  BreadcrumbItem,
  BreadcrumbLink,
  BreadcrumbList,
  BreadcrumbPage,
  BreadcrumbSeparator,
} from "#/components/ui/breadcrumb";
import { ScrollArea } from "#/components/ui/scroll-area";
import { SidebarInset, SidebarProvider, SidebarTrigger } from "#/components/ui/sidebar";
import { Skeleton } from "#/components/ui/skeleton";
import { cn } from "#/lib/utils";
import { AppSidebar } from "#/routes/(platform)/-components/app-sidebar";
import { PageHeaderProvider, usePageHeaderContext } from "#/routes/(platform)/-components/page-header-context";

export const Route = createFileRoute("/(platform)")({
  component: PlatformRoute,
});

function PlatformRoute() {
  const navigate = useNavigate();
  const router = useRouter();
  const { user, sessionEnd, isLoading } = useAuth();

  useEffect(() => {
    if (!isLoading && user === null) {
      // Signing in again leads back to this page, unless the user left on purpose.
      const search =
        sessionEnd === "signed-out"
          ? {}
          : { ended: sessionEnd === "expired" ? (true as const) : undefined, from: router.state.location.href };
      void navigate({ replace: true, search, to: "/auth" });
    }
  }, [isLoading, navigate, router, sessionEnd, user]);

  if (isLoading || user === null) return <Loading />;

  return (
    <PageHeaderProvider>
      <PlatformInner />
    </PageHeaderProvider>
  );
}

function PlatformInner() {
  const { breadcrumbs, isLoading, setActionsContainer } = usePageHeaderContext();
  const breadcrumbNodes = useMemo(() => {
    return breadcrumbs.map((item, index) => {
      const isLast = index === breadcrumbs.length - 1;
      // Small screens show the current page and its parent, which share the space left by the actions.
      const isDistant = index < breadcrumbs.length - 2;
      return (
        <Fragment key={`${item.label}-${index}`}>
          {index > 0 && <BreadcrumbSeparator className={cn("shrink-0", !isLast && "max-md:hidden")} />}
          <BreadcrumbItem
            className={cn(
              isLast ? "min-w-0" : index === 0 ? "shrink-0" : "min-w-10 md:max-w-64",
              isDistant && "max-md:hidden",
            )}
          >
            {isLast || !item.href ? (
              <BreadcrumbPage className={"truncate"}>{item.label}</BreadcrumbPage>
            ) : (
              <BreadcrumbLink
                asChild
                className={
                  "truncate rounded-sm outline-none focus-visible:ring-3 focus-visible:ring-ring/50 max-md:py-3"
                }
              >
                <Link to={item.href}>{item.label}</Link>
              </BreadcrumbLink>
            )}
          </BreadcrumbItem>
        </Fragment>
      );
    });
  }, [breadcrumbs]);

  return (
    <SidebarProvider>
      <AppSidebar />
      <SidebarInset className={"h-dvh w-0 overflow-hidden"}>
        <header className={"sticky top-0 z-20 flex h-12 shrink-0 items-center gap-2 border-b bg-sidebar px-4"}>
          <SidebarTrigger className={"-ml-1"} />
          {isLoading ? (
            <Skeleton className={"h-4 w-48"} />
          ) : breadcrumbs.length > 0 ? (
            <Breadcrumb className={"min-w-0"}>
              <BreadcrumbList className={"flex-nowrap"}>{breadcrumbNodes}</BreadcrumbList>
            </Breadcrumb>
          ) : null}
          <div className={"ml-auto flex shrink-0 items-center gap-2"} ref={setActionsContainer} />
        </header>

        {breadcrumbs.length > 0 && <h1 className={"sr-only"}>{breadcrumbs.at(-1)?.label}</h1>}

        <ScrollArea
          className={
            "h-[calc(100dvh-3rem-var(--concept-notice-height))] w-full min-w-0 overflow-x-hidden [view-transition-name:content]"
          }
        >
          <Outlet />
        </ScrollArea>
      </SidebarInset>
    </SidebarProvider>
  );
}
