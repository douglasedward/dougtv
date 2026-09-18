import Link from 'next/link';

export default function HomePage() {
  return (
    <main>
      <h1>DougTV</h1>
      <p>
        <Link href="/watch/demo">Watch the demo channel</Link>
      </p>
    </main>
  );
}
