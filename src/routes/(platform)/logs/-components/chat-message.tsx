import { mermaid } from "@streamdown/mermaid";
import type { UIMessage } from "@tanstack/ai-react";
import { BotIcon, CheckIcon, CopyIcon, UserIcon, WrenchIcon } from "lucide-react";
import { useCallback, useState } from "react";
import { Streamdown } from "streamdown";

import { Avatar, AvatarFallback } from "#/components/ui/avatar";
import { Badge } from "#/components/ui/badge";
import { Bubble, BubbleContent } from "#/components/ui/bubble";
import { Button } from "#/components/ui/button";
import { Message, MessageAvatar, MessageContent } from "#/components/ui/message";
import { cn } from "#/lib/utils";
import { parseWidget, type Widget } from "#/lib/widgets";
import { WidgetChart } from "#/routes/(platform)/logs/-components/widget-chart";
import { WidgetDataTable } from "#/routes/(platform)/logs/-components/widget-data-table";
import { WidgetStats } from "#/routes/(platform)/logs/-components/widget-stats";

type ChatMessageItemProps = {
  message: UIMessage;
  entryId?: string;
  groupName?: string;
  tableNameMap?: Record<string, string>;
};

function redactIds(text: string, entryId?: string, groupName?: string, tableNameMap?: Record<string, string>): string {
  let result = text;
  if (entryId && groupName && entryId !== groupName && entryId.length > 0) {
    result = result.replaceAll(entryId, groupName);
  }
  if (tableNameMap) {
    for (const [rawName, displayName] of Object.entries(tableNameMap)) {
      if (rawName !== displayName) {
        result = result.replaceAll(rawName, displayName);
      }
    }
  }
  return result;
}

function parseTextFromMessage(message: UIMessage) {
  return message.parts
    .map((part) => {
      if (part.type === "text" && typeof part.content === "string") {
        return part.content;
      }
      return "";
    })
    .filter((value) => value.length > 0)
    .join("\n");
}

function MarkdownMessage({ content, isUser }: { content: string; isUser: boolean }) {
  return (
    <Streamdown
      className={cn("text-sm leading-relaxed", isUser ? "streamdown-user" : "streamdown-assistant")}
      // Log contents reach the AI, so an image address could carry data to another site.
      disallowedElements={["img"]}
      mermaid={{ errorComponent: DiagramError }}
      plugins={{ mermaid }}
    >
      {content}
    </Streamdown>
  );
}

function DiagramError({ chart, retry }: { chart: string; retry: () => void }) {
  return (
    <div className={"flex flex-col items-start gap-3 rounded-md border p-3"}>
      <p>This diagram could not be drawn.</p>
      <pre className={"w-full font-mono text-xs wrap-anywhere whitespace-pre-wrap text-muted-foreground"}>{chart}</pre>
      <Button onClick={retry} size={"sm"} variant={"outline"}>
        Try Again
      </Button>
    </div>
  );
}

export function getMessageWidgets(message: UIMessage) {
  return message.parts.flatMap((part) => {
    if (part.type !== "tool-call" || part.name !== "render_widget") return [];
    const widget = parseWidget(part);
    return widget === null ? [] : [{ id: part.id, widget }];
  });
}

function MessageWidget({ widget }: { widget: Widget }) {
  if (widget.type === "chart") return <WidgetChart {...widget} />;
  if (widget.type === "stats") return <WidgetStats {...widget} />;
  return <WidgetDataTable {...widget} />;
}

function CopyButton({ text }: { text: string }) {
  const [copied, setCopied] = useState(false);

  const handleCopy = useCallback(() => {
    void navigator.clipboard.writeText(text).then(() => {
      setCopied(true);
      setTimeout(() => setCopied(false), 2000);
    });
  }, [text]);

  return (
    <Button
      aria-label={copied ? "Copied Message" : "Copy Message"}
      className={cn(
        "absolute top-1 right-1 opacity-0 group-hover:opacity-100 focus-visible:opacity-100 pointer-coarse:opacity-100",
        copied && "text-primary opacity-100",
      )}
      onClick={handleCopy}
      size={"icon-sm"}
      variant={"ghost"}
    >
      {copied ? <CheckIcon /> : <CopyIcon />}
    </Button>
  );
}

function BotAvatar() {
  return (
    <Avatar>
      <AvatarFallback>
        <BotIcon />
      </AvatarFallback>
    </Avatar>
  );
}

function UserAvatar() {
  return (
    <Avatar>
      <AvatarFallback className="bg-primary text-primary-foreground">
        <UserIcon />
      </AvatarFallback>
    </Avatar>
  );
}

export function ChatMessageItem({ message, entryId, groupName, tableNameMap }: ChatMessageItemProps) {
  const isUser = message.role === "user";
  const rawText = parseTextFromMessage(message);
  const text = isUser ? rawText : redactIds(rawText, entryId, groupName, tableNameMap);
  const toolCallCount = message.parts.filter((part) => part.type === "tool-call").length;

  const widgets = isUser ? [] : getMessageWidgets(message);

  if (text.length === 0 && widgets.length === 0) {
    return null;
  }

  return (
    <Message align={isUser ? "end" : "start"} className="group">
      <MessageAvatar>{isUser ? <UserAvatar /> : <BotAvatar />}</MessageAvatar>
      <MessageContent>
        {widgets.map(({ id, widget }) => (
          <div className="w-full min-w-0 rounded-xl border p-3" key={id}>
            <MessageWidget widget={widget} />
          </div>
        ))}

        {text.length > 0 && (
          <Bubble align={isUser ? "end" : "start"} variant={isUser ? "default" : "outline"}>
            <BubbleContent className="relative px-4 py-3">
              <div className={cn("text-sm", !isUser && "pr-6")}>
                <MarkdownMessage content={text} isUser={isUser} />
              </div>
              {!isUser && <CopyButton text={text} />}
            </BubbleContent>
          </Bubble>
        )}

        {!isUser && toolCallCount > 0 && (
          <Badge variant="outline">
            <WrenchIcon data-icon="inline-start" />
            {toolCallCount} {toolCallCount === 1 ? "tool call" : "tool calls"}
          </Badge>
        )}
      </MessageContent>
    </Message>
  );
}
