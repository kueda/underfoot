import Typography from '@mui/material/Typography';

// The title of an article, going by its URL
function articleTitle(source: string) {
  return decodeURIComponent(source.replace(/^.*\/wiki\//, '')).replace(/_/g, ' ');
}

// Credits the Wikipedia article a definition may be adapted from. Wikipedia's license requires a
// link to the article, a link to the license, and a mention that the text was changed. It says
// "may" because we don't know which definitions reuse text from their articles.
export default function WikipediaNotice({ source }: { source: string }) {
  return (
    <Typography variant="caption" component="p" color="text.secondary" sx={{ mt: 2 }}>
      May include text adapted from the Wikipedia article&nbsp;
      <a href={source} target="_blank" rel="noreferrer">{articleTitle(source)}</a>,&nbsp;
      <a href="https://creativecommons.org/licenses/by-sa/4.0/" target="_blank" rel="noreferrer">
        CC BY-SA 4.0
      </a>
    </Typography>
  );
}
