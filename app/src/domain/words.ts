// Numbers in words, as the screens say them.

/** How many, with the word for one or for more: "1 game", "31 games", "2 empty outlets". */
export function count(n: number, one: string, many = `${one}s`): string {
  return `${n} ${n === 1 ? one : many}`
}
