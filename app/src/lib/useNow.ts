import { useEffect, useState } from 'react'

/**
 * The time now, redrawn every `everyMs`: the one place screens read the clock,
 * so render stays pure and tests move time with fake timers.
 */
export function useNow(everyMs = 60_000): number {
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), everyMs)
    return () => clearInterval(timer)
  }, [everyMs])
  return now
}
