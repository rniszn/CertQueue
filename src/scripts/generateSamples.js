import path from 'node:path';
import { generateCertificatePdf } from '../services/pdfGenerator.js';

const SAMPLES_DIR = path.resolve('storage', 'samples');

const samples = [
  {
    filename: 'sample-normal.pdf',
    name: 'Asha Rao',
    eventName: 'Annual Engineering & Design Symposium 2026',
    eventDate: '2026-12-09',
    certificateNumber: 'CQ-99-1',
  },
  {
    filename: 'sample-100-chars.pdf',
    name: 'Alexandria Montgomery-Fitzwilliam of St. Catherine Institute of Technology and Applied Sciences',
    eventName: 'International Workshop on Distributed Systems & Queues',
    eventDate: '2026-12-09',
    certificateNumber: 'CQ-99-2',
  },
  {
    filename: 'sample-accented.pdf',
    name: 'José Álvarez-Muñoz',
    eventName: 'Global Open Source & Cloud Computing Summit 2026',
    eventDate: '2026-12-09',
    certificateNumber: 'CQ-99-3',
  },
];

async function main() {
  for (const sample of samples) {
    const outputPath = path.join(SAMPLES_DIR, sample.filename);
    await generateCertificatePdf({
      name: sample.name,
      eventName: sample.eventName,
      eventDate: sample.eventDate,
      certificateNumber: sample.certificateNumber,
      outputPath,
    });
    console.log(outputPath);
  }
}

main().catch((err) => {
  console.error('Failed to generate sample PDFs:', err);
  process.exit(1);
});
