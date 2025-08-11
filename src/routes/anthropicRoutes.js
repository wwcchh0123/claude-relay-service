/**
 * Anthropic 官方 API 兼容路由
 * 支持标准的 Anthropic API 格式：
 * - x-api-key header 认证
 * - anthropic-version header 验证
 * - 标准端点 /v1/messages
 */

const express = require('express')
const logger = require('../utils/logger')
const { authenticateApiKey } = require('../middleware/auth')

const router = express.Router()

// 🔧 Anthropic 版本验证中间件
const validateAnthropicVersion = (req, res, next) => {
  const anthropicVersion = req.headers['anthropic-version']
  const supportedVersions = ['2023-06-01', '2023-01-01']

  if (!anthropicVersion) {
    logger.warn('⚠️ Missing anthropic-version header')
    return res.status(400).json({
      type: 'invalid_request_error',
      message: 'Missing required header: anthropic-version'
    })
  }

  if (!supportedVersions.includes(anthropicVersion)) {
    logger.warn(`⚠️ Unsupported anthropic-version: ${anthropicVersion}`)
    return res.status(400).json({
      type: 'invalid_request_error', 
      message: `Unsupported anthropic-version: ${anthropicVersion}. Supported versions: ${supportedVersions.join(', ')}`
    })
  }

  logger.debug(`✅ Valid anthropic-version: ${anthropicVersion}`)
  req.anthropicVersion = anthropicVersion
  next()
}

// 🔧 从 api.js 复用的消息处理函数
async function handleMessagesRequest(req, res) {
  try {
    const startTime = Date.now()

    // 严格的输入验证
    if (!req.body || typeof req.body !== 'object') {
      return res.status(400).json({
        type: 'invalid_request_error',
        message: 'Request body must be a valid JSON object'
      })
    }

    if (!req.body.messages || !Array.isArray(req.body.messages)) {
      return res.status(400).json({
        type: 'invalid_request_error',
        message: 'Missing or invalid field: messages (must be an array)'
      })
    }

    if (req.body.messages.length === 0) {
      return res.status(400).json({
        type: 'invalid_request_error',
        message: 'Messages array cannot be empty'
      })
    }

    // 检查是否为流式请求
    const isStream = req.body.stream === true

    logger.api(
      `🚀 Processing Anthropic ${isStream ? 'stream' : 'non-stream'} request for key: ${req.apiKey.name}`
    )

    // 复用现有的处理逻辑 - 导入并调用原始处理函数
    const { default: originalHandler } = await import('./api.js')
    
    // 由于无法直接导入函数，我们复制核心逻辑
    const claudeRelayService = require('../services/claudeRelayService')
    const claudeConsoleRelayService = require('../services/claudeConsoleRelayService')
    const bedrockRelayService = require('../services/bedrockRelayService')
    const bedrockAccountService = require('../services/bedrockAccountService')
    const unifiedClaudeScheduler = require('../services/unifiedClaudeScheduler')
    const apiKeyService = require('../services/apiKeyService')
    const redis = require('../models/redis')
    const sessionHelper = require('../utils/sessionHelper')

    if (isStream) {
      // 流式响应
      res.setHeader('Content-Type', 'text/event-stream')
      res.setHeader('Cache-Control', 'no-cache')
      res.setHeader('Connection', 'keep-alive')
      res.setHeader('Access-Control-Allow-Origin', '*')
      res.setHeader('X-Accel-Buffering', 'no')

      // 禁用 Nagle 算法，确保数据立即发送
      if (res.socket && typeof res.socket.setNoDelay === 'function') {
        res.socket.setNoDelay(true)
      }

      let usageDataCaptured = false

      // 生成会话哈希用于sticky会话
      const sessionHash = sessionHelper.generateSessionHash(req.body)

      // 使用统一调度选择账号
      const requestedModel = req.body.model
      const { accountId, accountType } = await unifiedClaudeScheduler.selectAccountForApiKey(
        req.apiKey,
        sessionHash,
        requestedModel
      )

      // 根据账号类型选择对应的转发服务
      if (accountType === 'claude-official') {
        await claudeRelayService.relayStreamRequestWithUsageCapture(
          req.body,
          req.apiKey,
          res,
          req.headers,
          (usageData) => {
            if (
              usageData &&
              usageData.input_tokens !== undefined &&
              usageData.output_tokens !== undefined
            ) {
              const inputTokens = usageData.input_tokens || 0
              const outputTokens = usageData.output_tokens || 0
              const cacheCreateTokens = usageData.cache_creation_input_tokens || 0
              const cacheReadTokens = usageData.cache_read_input_tokens || 0
              const model = usageData.model || 'unknown'

              const { accountId: usageAccountId } = usageData
              apiKeyService
                .recordUsage(
                  req.apiKey.id,
                  inputTokens,
                  outputTokens,
                  cacheCreateTokens,
                  cacheReadTokens,
                  model,
                  usageAccountId
                )
                .catch((error) => {
                  logger.error('❌ Failed to record stream usage:', error)
                })

              if (req.rateLimitInfo) {
                const totalTokens = inputTokens + outputTokens + cacheCreateTokens + cacheReadTokens
                redis
                  .getClient()
                  .incrby(req.rateLimitInfo.tokenCountKey, totalTokens)
                  .catch((error) => {
                    logger.error('❌ Failed to update rate limit token count:', error)
                  })
                logger.api(`📊 Updated rate limit token count: +${totalTokens} tokens`)
              }

              usageDataCaptured = true
              logger.api(
                `📊 Anthropic stream usage recorded - Model: ${model}, Input: ${inputTokens}, Output: ${outputTokens}, Cache Create: ${cacheCreateTokens}, Cache Read: ${cacheReadTokens}, Total: ${inputTokens + outputTokens + cacheCreateTokens + cacheReadTokens} tokens`
              )
            }
          }
        )
      } else if (accountType === 'claude-console') {
        await claudeConsoleRelayService.relayStreamRequestWithUsageCapture(
          req.body,
          req.apiKey,
          res,
          req.headers,
          (usageData) => {
            if (
              usageData &&
              usageData.input_tokens !== undefined &&
              usageData.output_tokens !== undefined
            ) {
              const inputTokens = usageData.input_tokens || 0
              const outputTokens = usageData.output_tokens || 0
              const cacheCreateTokens = usageData.cache_creation_input_tokens || 0
              const cacheReadTokens = usageData.cache_read_input_tokens || 0
              const model = usageData.model || 'unknown'

              const usageAccountId = usageData.accountId
              apiKeyService
                .recordUsage(
                  req.apiKey.id,
                  inputTokens,
                  outputTokens,
                  cacheCreateTokens,
                  cacheReadTokens,
                  model,
                  usageAccountId
                )
                .catch((error) => {
                  logger.error('❌ Failed to record stream usage:', error)
                })

              if (req.rateLimitInfo) {
                const totalTokens = inputTokens + outputTokens + cacheCreateTokens + cacheReadTokens
                redis
                  .getClient()
                  .incrby(req.rateLimitInfo.tokenCountKey, totalTokens)
                  .catch((error) => {
                    logger.error('❌ Failed to update rate limit token count:', error)
                  })
                logger.api(`📊 Updated rate limit token count: +${totalTokens} tokens`)
              }

              usageDataCaptured = true
              logger.api(
                `📊 Anthropic stream usage recorded - Model: ${model}, Input: ${inputTokens}, Output: ${outputTokens}, Cache Create: ${cacheCreateTokens}, Cache Read: ${cacheReadTokens}, Total: ${inputTokens + outputTokens + cacheCreateTokens + cacheReadTokens} tokens`
              )
            }
          },
          accountId
        )
      } else if (accountType === 'bedrock') {
        try {
          const bedrockAccountResult = await bedrockAccountService.getAccount(accountId)
          if (!bedrockAccountResult.success) {
            throw new Error('Failed to get Bedrock account details')
          }

          const result = await bedrockRelayService.handleStreamRequest(
            req.body,
            bedrockAccountResult.data,
            res
          )

          if (result.usage) {
            const inputTokens = result.usage.input_tokens || 0
            const outputTokens = result.usage.output_tokens || 0

            apiKeyService
              .recordUsage(req.apiKey.id, inputTokens, outputTokens, 0, 0, result.model, accountId)
              .catch((error) => {
                logger.error('❌ Failed to record Bedrock stream usage:', error)
              })

            if (req.rateLimitInfo) {
              const totalTokens = inputTokens + outputTokens
              redis
                .getClient()
                .incrby(req.rateLimitInfo.tokenCountKey, totalTokens)
                .catch((error) => {
                  logger.error('❌ Failed to update rate limit token count:', error)
                })
              logger.api(`📊 Updated rate limit token count: +${totalTokens} tokens`)
            }

            usageDataCaptured = true
            logger.api(
              `📊 Anthropic Bedrock stream usage recorded - Model: ${result.model}, Input: ${inputTokens}, Output: ${outputTokens}, Total: ${inputTokens + outputTokens} tokens`
            )
          }
        } catch (error) {
          logger.error('❌ Bedrock stream request failed:', error)
          if (!res.headersSent) {
            return res.status(500).json({ 
              type: 'api_error',
              message: error.message 
            })
          }
          return undefined
        }
      }

      setTimeout(() => {
        if (!usageDataCaptured) {
          logger.warn(
            '⚠️ No usage data captured from Anthropic SSE stream - no statistics recorded'
          )
        }
      }, 1000)
    } else {
      // 非流式响应
      logger.info('📄 Starting Anthropic non-streaming request', {
        apiKeyId: req.apiKey.id,
        apiKeyName: req.apiKey.name
      })

      const sessionHash = sessionHelper.generateSessionHash(req.body)
      const requestedModel = req.body.model
      const { accountId, accountType } = await unifiedClaudeScheduler.selectAccountForApiKey(
        req.apiKey,
        sessionHash,
        requestedModel
      )

      let response

      if (accountType === 'claude-official') {
        response = await claudeRelayService.relayRequest(
          req.body,
          req.apiKey,
          req,
          res,
          req.headers
        )
      } else if (accountType === 'claude-console') {
        response = await claudeConsoleRelayService.relayRequest(
          req.body,
          req.apiKey,
          req,
          res,
          req.headers,
          accountId
        )
      } else if (accountType === 'bedrock') {
        try {
          const bedrockAccountResult = await bedrockAccountService.getAccount(accountId)
          if (!bedrockAccountResult.success) {
            throw new Error('Failed to get Bedrock account details')
          }

          const result = await bedrockRelayService.handleNonStreamRequest(
            req.body,
            bedrockAccountResult.data,
            req.headers
          )

          response = {
            statusCode: result.success ? 200 : 500,
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(result.success ? result.data : { 
              type: 'api_error',
              message: result.error 
            }),
            accountId
          }

          if (result.success && result.usage) {
            const responseData = JSON.parse(response.body)
            responseData.usage = result.usage
            response.body = JSON.stringify(responseData)
          }
        } catch (error) {
          logger.error('❌ Bedrock non-stream request failed:', error)
          response = {
            statusCode: 500,
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ 
              type: 'api_error',
              message: error.message 
            }),
            accountId
          }
        }
      }

      logger.info('📡 Anthropic API response received', {
        statusCode: response.statusCode,
        headers: JSON.stringify(response.headers),
        bodyLength: response.body ? response.body.length : 0
      })

      res.status(response.statusCode)

      const skipHeaders = ['content-encoding', 'transfer-encoding', 'content-length']
      Object.keys(response.headers).forEach((key) => {
        if (!skipHeaders.includes(key.toLowerCase())) {
          res.setHeader(key, response.headers[key])
        }
      })

      let usageRecorded = false

      try {
        const jsonData = JSON.parse(response.body)

        if (
          jsonData.usage &&
          jsonData.usage.input_tokens !== undefined &&
          jsonData.usage.output_tokens !== undefined
        ) {
          const inputTokens = jsonData.usage.input_tokens || 0
          const outputTokens = jsonData.usage.output_tokens || 0
          const cacheCreateTokens = jsonData.usage.cache_creation_input_tokens || 0
          const cacheReadTokens = jsonData.usage.cache_read_input_tokens || 0
          const model = jsonData.model || req.body.model || 'unknown'

          const { accountId: responseAccountId } = response
          await apiKeyService.recordUsage(
            req.apiKey.id,
            inputTokens,
            outputTokens,
            cacheCreateTokens,
            cacheReadTokens,
            model,
            responseAccountId
          )

          if (req.rateLimitInfo) {
            const totalTokens = inputTokens + outputTokens + cacheCreateTokens + cacheReadTokens
            await redis.getClient().incrby(req.rateLimitInfo.tokenCountKey, totalTokens)
            logger.api(`📊 Updated rate limit token count: +${totalTokens} tokens`)
          }

          usageRecorded = true
          logger.api(
            `📊 Anthropic non-stream usage recorded - Model: ${model}, Input: ${inputTokens}, Output: ${outputTokens}, Cache Create: ${cacheCreateTokens}, Cache Read: ${cacheReadTokens}, Total: ${inputTokens + outputTokens + cacheCreateTokens + cacheReadTokens} tokens`
          )
        }

        res.json(jsonData)
      } catch (parseError) {
        logger.warn('⚠️ Failed to parse Anthropic API response as JSON:', parseError.message)
        res.send(response.body)
      }

      if (!usageRecorded) {
        logger.warn(
          '⚠️ No usage data recorded for Anthropic non-stream request'
        )
      }
    }

    const duration = Date.now() - startTime
    logger.api(`✅ Anthropic request completed in ${duration}ms for key: ${req.apiKey.name}`)
    return undefined
  } catch (error) {
    logger.error('❌ Anthropic relay error:', error.message, {
      code: error.code,
      stack: error.stack
    })

    if (!res.headersSent) {
      let statusCode = 500
      let errorType = 'api_error'

      if (error.message.includes('Connection reset') || error.message.includes('socket hang up')) {
        statusCode = 502
        errorType = 'api_error'
      } else if (error.message.includes('Connection refused')) {
        statusCode = 502
        errorType = 'api_error'
      } else if (error.message.includes('timeout')) {
        statusCode = 504
        errorType = 'api_error'
      } else if (error.message.includes('resolve') || error.message.includes('ENOTFOUND')) {
        statusCode = 502
        errorType = 'api_error'
      }

      return res.status(statusCode).json({
        type: errorType,
        message: error.message || 'An unexpected error occurred'
      })
    } else {
      if (!res.destroyed && !res.finished) {
        res.end()
      }
      return undefined
    }
  }
}

// 🚀 Anthropic 标准消息端点 - /v1/messages
router.post('/v1/messages', validateAnthropicVersion, authenticateApiKey, handleMessagesRequest)

// 📋 Anthropic 标准模型列表端点 - /v1/models
router.get('/v1/models', validateAnthropicVersion, authenticateApiKey, async (req, res) => {
  try {
    const models = [
      {
        id: 'claude-3-5-sonnet-20241022',
        type: 'model',
        display_name: 'Claude 3.5 Sonnet',
        created_at: '2024-10-22T00:00:00Z'
      },
      {
        id: 'claude-3-5-haiku-20241022', 
        type: 'model',
        display_name: 'Claude 3.5 Haiku',
        created_at: '2024-10-22T00:00:00Z'
      },
      {
        id: 'claude-3-opus-20240229',
        type: 'model',
        display_name: 'Claude 3 Opus',
        created_at: '2024-02-29T00:00:00Z'
      },
      {
        id: 'claude-sonnet-4-20250514',
        type: 'model',
        display_name: 'Claude Sonnet 4',
        created_at: '2025-05-14T00:00:00Z'
      }
    ]

    res.json({
      data: models,
      has_more: false,
      first_id: models[0]?.id,
      last_id: models[models.length - 1]?.id
    })
  } catch (error) {
    logger.error('❌ Anthropic models list error:', error)
    res.status(500).json({
      type: 'api_error',
      message: 'Failed to get models list'
    })
  }
})

module.exports = router