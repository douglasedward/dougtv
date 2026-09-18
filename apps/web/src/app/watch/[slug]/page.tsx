import { Player } from '../../../components/player';

// Next 15 hands route params to a server component as a promise.
export default async function WatchPage({
  params,
}: {
  params: Promise<{ slug: string }>;
}): Promise<React.ReactElement> {
  const { slug } = await params;

  return (
    <main>
      <h1>{slug}</h1>
      <Player slug={slug} />
    </main>
  );
}
