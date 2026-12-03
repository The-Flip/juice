import type { Machine } from '@/api/schema'
import { MAP_KEY } from '@/domain/floorMap'
import { statusColour } from '@/domain/status'
import { useFloorCounts } from '@/floor/store'

/**
 * Under the floor map (IA §3 item 4): how many of juice's games are on, being
 * played and in need of someone, live, and a key to the map's colours. Games
 * juice doesn't monitor are in the key and not in the counts: nobody acts on
 * how many there are.
 */
export function CountsAndKey({ machines, readAt }: { machines: readonly Machine[]; readAt: number }) {
  const counts = useFloorCounts(machines, readAt)
  return (
    <div className="@container mt-3 space-y-3 px-2 md:px-0 wide:mt-4">
      <ul aria-label="Counts" className="flex flex-wrap gap-x-6 gap-y-1 text-lg tabular-nums md:text-2xl">
        <li>
          <Count value={counts.on} /> on
        </li>
        <li>
          <Count value={counts.playing} /> playing
        </li>
        <li>
          <Count value={counts.problems} /> {counts.problems === 1 ? 'problem' : 'problems'}
        </li>
        {/* Only when there is any: a dead strip mustn't read as a closed museum. */}
        {counts.unreachable > 0 && (
          <li>
            <Count value={counts.unreachable} /> unreachable
          </li>
        )}
      </ul>
      <ul aria-label="Key" className="grid grid-cols-2 gap-x-4 gap-y-1 text-sm text-muted-foreground @2xl:grid-cols-4 md:text-base">
        {MAP_KEY.map(({ label, status }) => (
          <li key={label} className="flex items-center gap-2">
            {/* The same as the tiles: the status's colour, or a plain outlined one. */}
            <span
              aria-hidden
              className={`size-3.5 shrink-0 rounded-sm ${status ? '' : 'border border-input bg-background'}`}
              style={status ? { backgroundColor: statusColour(status) } : undefined}
            />
            {label}
          </li>
        ))}
      </ul>
    </div>
  )
}

function Count({ value }: { value: number }) {
  return <span className="font-semibold">{value}</span>
}
