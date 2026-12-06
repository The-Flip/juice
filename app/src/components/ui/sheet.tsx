import * as React from 'react'
import { XIcon } from 'lucide-react'
import { Dialog as SheetPrimitive } from 'radix-ui'

import { cn } from '@/lib/utils'

// shadcn's sheet, made ours: only the parts the app uses, from the bottom
// only, no decorative shadow, and a close button big enough for a thumb. It
// stands on the bottom navigation bar rather than over it: the bar is on
// every screen, and stays in reach (`--nav-bar`, src/index.css). It
// is a Radix dialog: Escape and a tap outside close it. Modal, focus stays in
// it and a shade covers the page (Radix leaves the shade out when it isn't).

function Sheet(props: React.ComponentProps<typeof SheetPrimitive.Root>) {
  return <SheetPrimitive.Root data-slot="sheet" {...props} />
}

/** `closable` false leaves out the close button, for a sheet that can't close while something it shows is running. */
function SheetContent({ className, children, closable = true, ...props }: React.ComponentProps<typeof SheetPrimitive.Content> & { closable?: boolean }) {
  // What had the focus when it opened, which gets it back when it closes.
  const opener = React.useRef<HTMLElement | null>(null)
  return (
    <SheetPrimitive.Portal>
      <SheetPrimitive.Overlay className="fixed inset-0 z-50 bg-black/40 data-[state=open]:animate-in data-[state=open]:fade-in-0" />
      {/* Focus goes to the sheet itself, not its first button: a screen reader
          starts at the title, and the close button isn't lit up on every open. */}
      <SheetPrimitive.Content
        data-slot="sheet-content"
        onOpenAutoFocus={(event) => {
          event.preventDefault()
          opener.current = document.activeElement instanceof HTMLElement ? document.activeElement : null
          if (event.currentTarget instanceof HTMLElement) event.currentTarget.focus()
        }}
        // Back to what opened it, without scrolling to it: closing leaves the
        // page where the user left it, wherever that opener now is.
        onCloseAutoFocus={(event) => {
          event.preventDefault()
          opener.current?.focus({ preventScroll: true })
        }}
        className={cn(
          'fixed inset-x-0 bottom-(--nav-bar) z-50 mx-auto flex outline-none max-h-[50svh] w-full max-w-md flex-col gap-3 overflow-y-auto rounded-t-lg border border-b-0 bg-background p-4 md:text-lg data-[state=open]:animate-in data-[state=open]:slide-in-from-bottom',
          className,
        )}
        {...props}
      >
        {children}
        {closable && (
          <SheetPrimitive.Close className="absolute top-1 right-1 inline-flex size-11 items-center justify-center rounded-md text-muted-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none">
            <XIcon aria-hidden className="size-5" />
            <span className="sr-only">Close</span>
          </SheetPrimitive.Close>
        )}
      </SheetPrimitive.Content>
    </SheetPrimitive.Portal>
  )
}

function SheetTitle({ className, ...props }: React.ComponentProps<typeof SheetPrimitive.Title>) {
  return <SheetPrimitive.Title data-slot="sheet-title" className={cn('pr-10 text-xl font-semibold md:text-2xl', className)} {...props} />
}

function SheetDescription({ className, ...props }: React.ComponentProps<typeof SheetPrimitive.Description>) {
  return <SheetPrimitive.Description data-slot="sheet-description" className={cn(className)} {...props} />
}

export { Sheet, SheetContent, SheetTitle, SheetDescription }
