import { replace, type RouteObject } from 'react-router'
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
      { path: 'games', element: <Machines /> },
      // The list's address before it was called Games: a bookmark on the tablet still lands.
      // In its place in history, so Back goes past it rather than back into it.
      { path: 'machines', loader: ({ request }) => replace(`/games${new URL(request.url).search}`) },
      { path: 'm/:assetId', element: <Machine /> },
      // The states gallery is a development tool, left out of production builds.
      ...(import.meta.env.DEV ? [{ path: '_states', element: <States /> }] : []),
      { path: '*', element: <NotFound /> },
    ],
  },
]
