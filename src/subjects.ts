/** A literal publish subject or a subscription pattern with whole-token wildcards. */
export function validSubject(value: unknown, pattern = false): value is string {
  if (typeof value !== "string" || !value || /[\s\x00-\x1f\x7f]/u.test(value))
    return false;
  const tokens = value.split(".");
  return tokens.every(
    (s, i) =>
      s.length > 0 &&
      (!/[* >]/.test(s) ||
        (pattern && (s === "*" || (s === ">" && i === tokens.length - 1)))),
  );
}

export function matches(pattern: string, subject: string): boolean {
  if (pattern === subject) return true;
  const tokens = subject.split(".");
  const parts = pattern.split(".");
  for (let i = 0; i < parts.length; i++) {
    if (i === tokens.length) return false;
    if (parts[i] === ">") return true;
    if (parts[i] !== "*" && parts[i] !== tokens[i]) return false;
  }
  return parts.length === tokens.length;
}

/** True if some literal subject would match both patterns. */
export function overlaps(a: string, b: string): boolean {
  const left = a.split("."),
    right = b.split(".");
  for (let i = 0; i < Math.min(left.length, right.length); i++) {
    const x = left[i],
      y = right[i];
    if (x === ">" || y === ">") return true;
    if (x !== "*" && y !== "*" && x !== y) return false;
  }
  return left.length === right.length;
}

export function covers(outer: string, inner: string): boolean {
  const all = outer.split("."),
    sub = inner.split(".");
  for (let i = 0; i < all.length; ++i) {
    if (i === sub.length) return false;
    if (all[i] === ">") return true;
    if (sub[i] === ">" || (all[i] !== "*" && all[i] !== sub[i])) return false;
  }
  return all.length === sub.length;
}

class Branch<T> {
  children = new Map<string, Branch<T>>();
  values = new Set<T>();
}

/** Iterative traversal keeps deeply nested, valid subjects off the call stack. */
export class SubjectIndex<T> {
  private root = new Branch<T>();
  add(pattern: string, value: T) {
    let node = this.root;
    for (const token of pattern.split(".")) {
      let child = node.children.get(token);
      if (!child) node.children.set(token, (child = new Branch()));
      node = child;
    }
    node.values.add(value);
  }
  delete(pattern: string, value: T) {
    const path: [Branch<T>, string][] = [];
    let node = this.root;
    for (const token of pattern.split(".")) {
      const child = node.children.get(token);
      if (!child) return;
      path.push([node, token]);
      node = child;
    }
    node.values.delete(value);
    while (path.length && !node.values.size && !node.children.size) {
      const [parent, token] = path.pop()!;
      parent.children.delete(token);
      node = parent;
    }
  }
  find(subject: string) {
    const result: T[] = [];
    let frontier = [this.root];
    for (const token of subject.split(".")) {
      const next: Branch<T>[] = [];
      for (const node of frontier) {
        const tail = node.children.get(">");
        if (tail) for (const value of tail.values) result.push(value);
        const exact = node.children.get(token),
          star = node.children.get("*");
        if (exact) next.push(exact);
        if (star) next.push(star);
      }
      if (!next.length) return result;
      frontier = next;
    }
    for (const node of frontier) for (const v of node.values) result.push(v);
    return result;
  }
}
