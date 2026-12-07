import { replace, type RouteObject } from 'react-router'
import { Shell } from '@/components/Shell'
import { Hub } from '@/screens/Hub'
import { Game } from '@/screens/Game'
import { FloorMapEditor } from '@/screens/FloorMapEditor'
import { Games } from '@/screens/Games'
import { NotFound } from '@/screens/NotFound'
import { States } from '@/screens/States'
import { Strip } from '@/screens/Strip'
import { Outlets } from '@/screens/Outlets'
import { PlugIn } from '@/screens/PlugIn'
import { Calibration } from '@/screens/Calibration'
import { CalibrateGame } from '@/screens/CalibrateGame'

export const routes: RouteObject[] = [
  {
    element: <Shell />,
    children: [
      { index: true, element: <Hub /> },
      { path: 'games', element: <Games /> },
      // The list's address before it was called Games: a bookmark on the tablet still lands.
      // In its place in history, so Back goes past it rather than back into it.
      { path: 'machines', loader: ({ request }) => replace(`/games${new URL(request.url).search}`) },
      { path: 'm/:assetId', element: <Game /> },
      { path: 'floor-map/edit', element: <FloorMapEditor /> },
      { path: 'outlets', element: <Outlets /> },
      { path: 'outlets/plug-in/:assetId', element: <PlugIn /> },
      { path: 'outlets/:deviceId', element: <Strip /> },
      { path: 'calibration', element: <Calibration /> },
      { path: 'calibration/:assetId', element: <CalibrateGame /> },
      // The states gallery is a development tool, left out of production builds.
      ...(import.meta.env.DEV ? [{ path: '_states', element: <States /> }] : []),
      { path: '*', element: <NotFound /> },
    ],
  },
]
