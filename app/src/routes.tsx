import type { RouteObject } from 'react-router'
import { Shell } from '@/components/Shell'
import { Hub } from '@/screens/Hub'
import { Machine } from '@/screens/Machine'
import { Machines } from '@/screens/Machines'
import { NotFound } from '@/screens/NotFound'
import { States } from '@/screens/States'

export const routes: RouteObject[] = [
  {
    element: <Shell />,
    children: [
      { index: true, element: <Hub /> },
      { path: 'machines', element: <Machines /> },
      { path: 'm/:assetId', element: <Machine /> },
      // The states gallery is a development tool, left out of production builds.
      ...(import.meta.env.DEV ? [{ path: '_states', element: <States /> }] : []),
      { path: '*', element: <NotFound /> },
    ],
  },
]
