import { createFileRoute, Link } from "@tanstack/react-router";
import { ArrowRightIcon } from "lucide-react";
import type { ReactNode } from "react";

import { Button } from "#/components/ui/button";
import { homeHead } from "#/lib/seo";
import { SampleDemo } from "#/routes/(public)/-components/sample-demo";

export const Route = createFileRoute("/(public)/")({
  component: LandingPage,
  head: homeHead,
});

const SECTIONS = [
  { href: "#formats", label: "Formats" },
  { href: "#how-it-works", label: "How It Works" },
  { href: "#features", label: "Features" },
];

// The excerpts are the opening lines of files in `samples`.
const FORMATS = [
  {
    title: "Structured",
    formats: "JSON, NDJSON, CSV, TSV, XML, and Excel workbooks",
    description: "Each field becomes a column. Fields that few rows have are kept together in one extra column.",
    file: "machine_events.jsonl",
    excerpt: `{"timestamp": "2025-01-01T00:02:01Z", "machine_id": "MCH0003", "severity": "INFO", "event_code": "STATE_CHANGE", "message": "Chamber C1 entered PROCESSING"}`,
  },
  {
    title: "Semi-Structured",
    formats: "Key-value pairs, syslog, and web server access logs",
    description: "AI works out which parts of each line are fields, then names them.",
    file: "tool_syslog.log",
    excerpt:
      "Apr 17 08:03:15 fabhost1 tool-agent[2241]: tool=ETCH-01 chamber=A severity=INFO event=RUN_START run_id=RUN-20260417-ETCH-001 lot=LOT9001 wafer=W01 recipe=ETCH_OXIDE_V3",
  },
  {
    title: "Unstructured",
    formats: "Plain text, stack traces, and application output",
    description: "An event that runs over several lines stays together as one row.",
    file: "wafer_transfer_events.log",
    excerpt: `01/01/2025 00:00:02.4290 Machine:MCH0001 (Rel:VER0001, RHEUOPIVR [2100] [ha], RHEU_RYVU_Wrapper.cpp, ?,?, 529)
SYSTEM EVENT: RH-8052 DEFAULT
IVR complete move
IVR is now at logical position: RYUVXA_IVR_LOGICAL_POS_RED_2_UP_EXCHANGE`,
  },
];

const STEPS = [
  {
    title: "Upload Your Logs",
    description:
      "Add up to 20 files at a time, 25 MB in total. ZIP, gzip, and tar archives are unpacked, and each workbook sheet is read.",
  },
  {
    title: "Let It Parse",
    description:
      "Files are parsed in the background. Each one shows its progress, its warnings, and how confident the parser is.",
  },
  {
    title: "Work With the Tables",
    description: "Open a table to search it, ask about it in the chat, or download the rows.",
  },
];

const FEATURES = [
  {
    title: "Search and Filter",
    description: "Search a table, filter by any field, or narrow it down to a time range.",
  },
  {
    title: "Ask in Plain English",
    description: "The assistant queries your tables with read-only SQL and answers with text, tables, and charts.",
  },
  {
    title: "Incident Reports",
    description: "Generate a report with the severity, top errors, likely root cause, anomalies, and next steps.",
  },
  {
    title: "Table Summaries",
    description: "Get a short summary of a table, with its errors and what to check next.",
  },
  {
    title: "Exports",
    description: "Download a table as CSV or Excel, or only the rows that match your filters.",
  },
  {
    title: "Originals Kept",
    description: "Every upload stays available to download, exactly as it was, until you delete it.",
  },
];

const LINK =
  "rounded-sm outline-none transition-colors hover:text-foreground focus-visible:ring-3 focus-visible:ring-ring/50";

function LandingPage() {
  return (
    <div className={"min-h-dvh overflow-x-hidden"}>
      <header className={"mx-auto flex max-w-7xl items-center justify-between gap-4 px-4 py-4 md:px-6"}>
        <img alt={"Logdog"} className={"h-9 w-auto sm:h-11"} src={"/logo-dark.png"} />

        <nav aria-label={"Sections"} className={"hidden items-center gap-7 text-sm text-muted-foreground md:flex"}>
          {SECTIONS.map(({ href, label }) => (
            <a className={LINK} href={href} key={href}>
              {label}
            </a>
          ))}
        </nav>

        <div className={"flex items-center gap-1 sm:gap-3"}>
          <Button asChild variant={"ghost"}>
            <Link to={"/auth"}>Sign In</Link>
          </Button>
          <Button asChild>
            <Link to={"/auth/new"}>Sign Up</Link>
          </Button>
        </div>
      </header>

      <main className={"[view-transition-name:content]"}>
        <section className={"mx-auto max-w-7xl px-4 pt-8 pb-16 md:px-6 md:pt-12 md:pb-28"}>
          <h1
            className={
              "text-[2.75rem] leading-[1.02] font-extrabold tracking-tighter text-balance sm:text-6xl lg:text-7xl"
            }
          >
            Parse any log. <span className={"block text-primary"}>Then ask it questions.</span>
          </h1>

          <div className={"mt-6 mb-10 flex flex-col gap-7 md:mb-12 lg:flex-row lg:items-end lg:justify-between"}>
            <p className={"max-w-2xl text-lg leading-relaxed text-pretty text-muted-foreground"}>
              Logdog finds the fields in raw log files and turns them into tables you can search, chart, and export.
              There are no parsing rules to write.
            </p>
            <div className={"flex flex-col gap-3 sm:flex-row"}>
              <SignUpButton />
              <Button asChild className={"h-12 px-6 text-base"} size={"lg"} variant={"outline"}>
                <a href={"#how-it-works"}>See How It Works</a>
              </Button>
            </div>
          </div>

          <SampleDemo />
        </section>

        <section className={"mx-auto max-w-7xl scroll-mt-4 px-4 pb-16 md:px-6 md:pb-28"} id={"formats"}>
          <SectionTitle description={"The files don't need to share a format, even inside one archive."}>
            One parser for the formats you already have.
          </SectionTitle>

          <div className={"mt-10 border-b md:mt-14"}>
            {FORMATS.map(({ title, formats, description, file, excerpt }) => (
              <article className={"grid gap-5 border-t py-8 lg:grid-cols-[2fr_3fr] lg:gap-12 lg:py-10"} key={title}>
                <div className={"flex flex-col gap-2"}>
                  <h3 className={"text-2xl font-bold tracking-tight"}>{title}</h3>
                  <p>{formats}</p>
                  <p className={"max-w-md text-pretty text-muted-foreground"}>{description}</p>
                </div>
                <figure className={"flex min-w-0 flex-col gap-3"}>
                  <figcaption className={"text-sm text-muted-foreground"}>{file}</figcaption>
                  <pre
                    className={
                      "border-l-2 border-primary pl-4 font-mono text-[13px] leading-6 wrap-anywhere whitespace-pre-wrap"
                    }
                  >
                    {excerpt}
                  </pre>
                </figure>
              </article>
            ))}
          </div>
        </section>

        <section className={"scroll-mt-0 border-y bg-card py-16 md:py-24"} id={"how-it-works"}>
          <div className={"mx-auto max-w-7xl px-4 md:px-6"}>
            <SectionTitle>From raw files to tables in three steps.</SectionTitle>
            <ol className={"mt-10 grid gap-10 md:mt-14 md:grid-cols-3 md:gap-12"}>
              {STEPS.map(({ title, description }, index) => (
                <li className={"flex flex-col gap-3"} key={title}>
                  <span
                    aria-hidden
                    className={"text-6xl leading-none font-extrabold text-primary tabular-nums md:text-7xl"}
                  >
                    {index + 1}
                  </span>
                  <h3 className={"mt-2 text-xl font-semibold"}>{title}</h3>
                  <p className={"leading-relaxed text-pretty text-muted-foreground"}>{description}</p>
                </li>
              ))}
            </ol>
          </div>
        </section>

        <section
          className={
            "mx-auto grid max-w-7xl scroll-mt-4 gap-10 px-4 py-16 md:px-6 md:py-28 lg:grid-cols-[2fr_3fr] lg:gap-12"
          }
          id={"features"}
        >
          <SectionTitle>Everything after the upload, in one place.</SectionTitle>
          <dl className={"grid gap-x-12 sm:grid-cols-2"}>
            {FEATURES.map(({ title, description }) => (
              <div className={"flex flex-col gap-1.5 border-t py-6"} key={title}>
                <dt className={"text-lg font-semibold"}>{title}</dt>
                <dd className={"leading-relaxed text-pretty text-muted-foreground"}>{description}</dd>
              </div>
            ))}
          </dl>
        </section>

        <section className={"bg-primary text-primary-foreground"}>
          <div
            className={
              "mx-auto flex max-w-7xl flex-col items-start gap-8 px-4 py-16 md:px-6 md:py-24 lg:flex-row lg:items-end lg:justify-between"
            }
          >
            <div className={"flex flex-col gap-5"}>
              <h2
                className={"max-w-3xl text-4xl leading-[1.05] font-extrabold tracking-tighter text-balance md:text-6xl"}
              >
                Your logs have been trying to tell you something.
              </h2>
              <p className={"text-lg"}>All you need is an email address and a password. No card required.</p>
            </div>
            <SignUpButton
              className={
                "bg-primary-foreground text-foreground hover:bg-primary-foreground/85 focus-visible:border-primary-foreground focus-visible:ring-primary-foreground/50"
              }
            />
          </div>
        </section>
      </main>

      <footer
        className={
          "mx-auto flex max-w-7xl flex-col gap-6 px-4 py-10 text-sm text-muted-foreground md:flex-row md:items-center md:justify-between md:px-6"
        }
      >
        <img alt={"Logdog"} className={"h-9 w-auto self-start"} src={"/logo-dark.png"} />
        <p className={"max-md:order-last"}>© 2026 Dennise Catolos. All logs welcome.</p>
        <nav
          aria-label={"Footer"}
          className={"flex gap-x-6 max-md:-my-2 max-md:flex-col [&_a]:max-md:py-3 [&>div]:flex [&>div]:gap-x-6"}
        >
          <div>
            {SECTIONS.map(({ href, label }) => (
              <a className={LINK} href={href} key={href}>
                {label}
              </a>
            ))}
          </div>
          <div>
            <a className={LINK} href={"https://dennise.me/privacy"}>
              Privacy
            </a>
            <a className={LINK} href={"https://dennise.me/terms"}>
              Terms
            </a>
          </div>
        </nav>
      </footer>
    </div>
  );
}

function SectionTitle({ children, description }: { children: ReactNode; description?: string }) {
  return (
    <div className={"flex flex-col gap-4"}>
      <h2 className={"max-w-2xl text-3xl leading-[1.1] font-bold tracking-tight text-balance md:text-5xl"}>
        {children}
      </h2>
      {description !== undefined && <p className={"max-w-xl text-lg text-muted-foreground"}>{description}</p>}
    </div>
  );
}

function SignUpButton({ className }: { className?: string }) {
  return (
    <Button asChild className={`h-12 px-6 text-base font-semibold ${className ?? ""}`} size={"lg"}>
      <Link to={"/auth/new"}>
        Start Parsing Free
        <ArrowRightIcon data-icon={"inline-end"} />
      </Link>
    </Button>
  );
}
