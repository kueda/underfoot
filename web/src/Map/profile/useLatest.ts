import { useEffect, useRef, useState } from 'react';

import { addLog } from '../../useAppStore';

// Reads something each time the input changes, unless it's null. Until that's
// done, this returns what it read for the previous input, so it follows along
// while someone drags a line.
export function useLatest<Input, Output>(
  input: Input | null,
  read: (input: Input) => Promise<Output>,
  description: string,
) {
  const [output, setOutput] = useState<Output>();
  const latest = useRef({ read, description });
  latest.current = { read, description };
  const readCount = useRef(0);
  // The most recent read whose output was shown. Older ones can finish later.
  const shownRead = useRef(0);

  useEffect(() => {
    readCount.current += 1;
    const count = readCount.current;
    if (input === null) {
      shownRead.current = count;
      setOutput(undefined);
      return;
    }
    async function update(currentInput: Input) {
      const newOutput = await latest.current.read(currentInput);
      if (count < shownRead.current) return;
      shownRead.current = count;
      setOutput(newOutput);
    }
    update(input).catch((error: Error) => {
      const message = `Failed to read ${latest.current.description}`;
      addLog(`${message}: ${error.message}`);
      console.error(message, error);
    });
  }, [input]);

  return output;
}
