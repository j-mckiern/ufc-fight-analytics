export function NoCards({ title, children }: { title: string; children: string }) {
  return (
    <section className="hero">
      <div className="wrap">
        <div className="stack">
          <h1>{title}</h1>
          <p className="lede">{children}</p>
        </div>
      </div>
    </section>
  );
}
