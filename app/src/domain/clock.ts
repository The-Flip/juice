// Clock times, as a person reads them.

const clockTime = new Intl.DateTimeFormat('en-US', { hour: 'numeric', minute: '2-digit' })

/** "2:05 PM". */
export function clockText(at: number): string {
  // Newer ICU puts a narrow no-break space before AM/PM; plain text reads the same.
  return clockTime.format(at).replace(/ /g, ' ')
}

/** "As of 2:05 PM": when a snapshot was read, for a screen that doesn't update by itself. */
export function asOfText(at: number): string {
  return `As of ${clockText(at)}`
}
