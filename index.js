require('dotenv').config();
const express = require('express');
const { sendToKafka } = require('./kafka');
const app = express();
app.use(express.json());

app.post('/send/kafka', async (req, res) => {
  try {
    await sendToKafka(req.body); 
    res.json({ status: 'success' });
  } catch (err) {
    console.error(err);
    res.status(500).json({ status: 'error', message: err.message });
  }
});

app.listen(3000, () => console.log('Server running on port 3000'));
